/**
 * Forwards pending `ask_user_question` requests from the DSH event stream to
 * the Feishu chats that own the asking session, as interactive option cards.
 * A button tap answers through `/api/respond`, racing the Web UI card on
 * equal footing (first answer wins; late taps are told the question closed).
 *
 * Event stream contract (DSH `dsh-host-apiproxy`):
 * - `GET /api/events.mux` is WebSocket-only in the web deployment (a plain
 *   GET answers 426); the socket is downlink-only and the server closes any
 *   client that sends (1008 "downlink only").
 * - Every frame is a text JSON server-request envelope; the interesting
 *   payload types are `question/requested` (rpcId + sessionId + questions)
 *   and `question/resolved` (questionRpcId + outcome).
 * - Connecting replays the still-pending questions, so a relay restart
 *   re-receives them; per-bot delivery bookkeeping keeps that from
 *   double-sending cards within one relay lifetime.
 */

const DEFAULT_RECONNECT_DELAY_MS = 3_000;
const MAX_RECONNECT_DELAY_MS = 30_000;
const DEFAULT_OPEN_TIMEOUT_MS = 15_000;
const MULTI_SELECT_DONE = '__multi_select_done__';
const MAX_BUTTON_LABEL_CHARS = 24;

function truncatedLabel(label) {
  const text = String(label ?? '');
  return text.length > MAX_BUTTON_LABEL_CHARS ? `${text.slice(0, MAX_BUTTON_LABEL_CHARS - 1)}…` : text;
}

function questionMarkdown(index, question) {
  const header = question.header ? `**${question.header}**` : `**问题 ${index + 1}**`;
  const body = `${question.question ?? ''}${question.detail ? `\n${question.detail}` : ''}`;
  const options = question.options ?? [];
  const optionLines = options.length > 0
    ? options.map((option, optionIndex) => (
      `${optionIndex + 1}. **${option.label}**${option.description ? ` — ${option.description}` : ''}`
    )).join('\n')
    : '（本题没有预置选项，请在 DeepSeek Harness 网页中文字作答）';
  const multiSelectHint = question.multiSelect === true
    ? '\n_（多选：逐个点击选项，选好后点“完成多选”）_'
    : '';
  return `${header}\n${body}\n${optionLines}${multiSelectHint}`;
}

function callbackValue(appId, rpcId, questionId, selected) {
  return { b: appId, q: rpcId, a: questionId, s: selected };
}

function card20(questionRequest, appId) {
  const rpcId = questionRequest.rpcId;
  const elements = [];
  questionRequest.questions.forEach((question, index) => {
    elements.push({ tag: 'markdown', content: questionMarkdown(index, question) });
    const actions = (question.options ?? []).map((option) => ({
      tag: 'button',
      text: { tag: 'plain_text', content: truncatedLabel(option.label) },
      type: 'default',
      behaviors: [{ type: 'callback', value: callbackValue(appId, rpcId, question.id, option.label) }],
    }));
    if (question.multiSelect === true) {
      actions.push({
        tag: 'button',
        text: { tag: 'plain_text', content: '完成多选' },
        type: 'primary',
        behaviors: [{ type: 'callback', value: callbackValue(appId, rpcId, question.id, MULTI_SELECT_DONE) }],
      });
    }
    if (actions.length > 0) elements.push({ tag: 'action', actions });
  });
  return {
    schema: '2.0',
    config: { update_multi: true },
    header: {
      title: { tag: 'plain_text', content: 'DeepSeek Harness 提问' },
      template: 'blue',
    },
    body: { elements },
  };
}

function card10(questionRequest, appId) {
  const rpcId = questionRequest.rpcId;
  const elements = [];
  questionRequest.questions.forEach((question, index) => {
    elements.push({
      tag: 'div',
      text: { tag: 'lark_md', content: questionMarkdown(index, question) },
    });
    const actions = (question.options ?? []).map((option) => ({
      tag: 'button',
      text: { tag: 'plain_text', content: truncatedLabel(option.label) },
      type: 'default',
      value: callbackValue(appId, rpcId, question.id, option.label),
    }));
    if (question.multiSelect === true) {
      actions.push({
        tag: 'button',
        text: { tag: 'plain_text', content: '完成多选' },
        type: 'primary',
        value: callbackValue(appId, rpcId, question.id, MULTI_SELECT_DONE),
      });
    }
    if (actions.length > 0) elements.push({ tag: 'action', actions });
  });
  return {
    config: { wide_screen_mode: true },
    header: {
      title: { tag: 'plain_text', content: 'DeepSeek Harness 提问' },
      template: 'blue',
    },
    elements,
  };
}

/**
 * One pending question batch plus everything the card flow needs to settle it.
 */
class PendingQuestion {
  rpcId;
  sessionId;
  questions;
  /** @type {Map<string, Set<string>|string>} question id -> selected label(s) */
  selections = new Map();
  /** @type {Set<string>} question ids whose multi-select was confirmed */
  confirmed = new Set();
  /** @type {Map<string, {appId: string, receiveIdType: string, receiveId: string}>} */
  deliveries = new Map();

  constructor(rpcId, sessionId, questions) {
    this.rpcId = rpcId;
    this.sessionId = sessionId;
    this.questions = questions;
  }

  answerPayload() {
    return {
      sessionId: this.sessionId,
      answer: {
        answers: this.questions.map((question) => {
          const selected = this.selections.get(question.id);
          return {
            id: question.id,
            selected: selected instanceof Set ? [...selected] : [selected],
          };
        }),
      },
    };
  }

  summaryText() {
    return this.questions.map((question, index) => {
      const selected = this.selections.get(question.id);
      const answer = selected instanceof Set ? [...selected].join('、') : selected;
      return `${index + 1}. ${answer ?? '（未答）'}`;
    }).join('\n');
  }

  isSettledByCards() {
    // A batch containing an option-less question can never be answered from
    // cards alone; it stays open until the web UI answers or it is resolved.
    if (this.questions.some((question) => (question.options ?? []).length === 0)) return false;
    return this.questions.every((question) => (
      question.multiSelect === true ? this.confirmed.has(question.id) : this.selections.has(question.id)
    ));
  }
}

export class FeishuQuestionRelay {
  #baseUrl;
  #logger;
  #WebSocketImpl;
  #fetchImpl;
  #reconnectDelayMs;
  #openTimeoutMs;
  /** @type {Map<string, {appId: string, client: object, owners: Set<string>, state: object, preferCard10: boolean}>} */
  #bots = new Map();
  /** @type {Map<string, PendingQuestion>} */
  #pending = new Map();
  #started = false;
  #closed = false;
  #socket = null;
  #sleepTimer = null;
  #sleepResolve = null;
  #loopPromise = null;
  #status;

  constructor({
    baseUrl,
    logger = console,
    WebSocketImpl = globalThis.WebSocket,
    fetchImpl = globalThis.fetch?.bind(globalThis),
    reconnectDelayMs = DEFAULT_RECONNECT_DELAY_MS,
    openTimeoutMs = DEFAULT_OPEN_TIMEOUT_MS,
  }) {
    if (!baseUrl) throw new TypeError('FeishuQuestionRelay requires the Harness base URL');
    if (typeof WebSocketImpl !== 'function') throw new TypeError('FeishuQuestionRelay requires a WebSocket implementation');
    if (typeof fetchImpl !== 'function') throw new TypeError('FeishuQuestionRelay requires a fetch implementation');
    this.#baseUrl = new URL(baseUrl);
    this.#logger = logger;
    this.#WebSocketImpl = WebSocketImpl;
    this.#fetchImpl = fetchImpl;
    this.#reconnectDelayMs = reconnectDelayMs;
    this.#openTimeoutMs = openTimeoutMs;
    this.#status = {
      started: false,
      connected: false,
      questionsReceived: 0,
      cardsDelivered: 0,
      cardFailures: 0,
      answersSubmitted: 0,
      answersAccepted: 0,
      unauthorizedActions: 0,
      lastError: null,
    };
  }

  get status() {
    return structuredClone(this.#status);
  }

  /** Register one bot runtime. Cards for new pending questions follow immediately. */
  attachBot({ appId, client, ownerOpenIds, state }) {
    if (this.#closed) {
      this.#logger.warn?.('[dsh-feishu] question relay attach after close ignored:', appId);
      return;
    }
    if (!appId || !client) throw new TypeError('attachBot requires appId and client');
    const owners = new Set(
      (Array.isArray(ownerOpenIds) ? ownerOpenIds : [ownerOpenIds])
        .filter((id) => typeof id === 'string' && id),
    );
    if (owners.size === 0) throw new TypeError('attachBot requires at least one owner open_id');
    this.#bots.set(appId, { appId, client, owners, state, preferCard10: false });
    // A question that arrived before this bot registered still deserves a card.
    for (const pending of this.#pending.values()) {
      if (!pending.deliveries.has(appId)) {
        this.#deliverToBot(this.#bots.get(appId), pending).catch((error) => {
          this.#status.cardFailures += 1;
          this.#logger.warn?.('[dsh-feishu] question card delivery failed:', error?.message ?? error);
        });
      }
    }
  }

  detachBot(appId) {
    this.#bots.delete(appId);
  }

  start() {
    if (this.#closed || this.#started) return;
    this.#started = true;
    this.#status.started = true;
    this.#loopPromise = this.#loop();
  }

  async close() {
    if (this.#closed) return;
    this.#closed = true;
    this.#status.started = false;
    this.#status.connected = false;
    if (this.#sleepTimer !== null) {
      clearTimeout(this.#sleepTimer);
      this.#sleepTimer = null;
    }
    // Resolve an in-flight reconnect sleep so awaiting #loopPromise cannot
    // deadlock: clearTimeout alone would leave the promise unsettled.
    this.#sleepResolve?.();
    this.#sleepResolve = null;
    this.#socket?.close?.();
    this.#socket = null;
    // Pending questions are session-owned, not relay-owned: cancelling them
    // from here would kill the Web UI card too. Just forget them locally;
    // the stream replay re-delivers them after the next plugin start.
    this.#pending.clear();
    await this.#loopPromise?.catch(() => undefined);
    this.#loopPromise = null;
  }

  /**
   * `card.action.trigger` handler for the runtime's EventDispatcher. Late or
   * forged taps can only ever produce a rejected `/api/respond`.
   */
  async handleCardAction(event) {
    const value = event?.action?.value;
    if (!value || typeof value !== 'object' || !value.b || !value.q) return;
    const bot = this.#bots.get(value.b);
    const operatorOpenId = event?.operator?.open_id;
    if (!bot || !operatorOpenId || !bot.owners.has(operatorOpenId)) {
      this.#status.unauthorizedActions += 1;
      return;
    }
    const pending = this.#pending.get(value.q);
    if (!pending) {
      // The question was answered or resolved elsewhere; the tap carries no
      // chat id, so feedback goes to the log only.
      this.#logger.info?.('[dsh-feishu] ignored a card action for a settled question:', value.q);
      return;
    }
    const question = pending.questions.find((item) => item.id === value.a);
    if (!question) return;
    const knownLabel = (question.options ?? []).some((option) => option.label === value.s);

    if (value.s === MULTI_SELECT_DONE) {
      const selected = pending.selections.get(question.id);
      if (question.multiSelect === true && selected instanceof Set) {
        if (selected.size === 0) {
          await this.#notify(pending, '⚠️ 多选题至少需要选择一项。');
          return;
        }
        pending.confirmed.add(question.id);
        await this.#notify(pending, `✅ 已确认多选：\n${pending.summaryText()}`);
        await this.#trySubmit(pending);
      }
      return;
    }
    if (!knownLabel) {
      // A forged or stale label must not pollute the local answer state.
      this.#logger.warn?.('[dsh-feishu] ignored a card action with an unknown option label:', value.s);
      return;
    }

    if (question.multiSelect === true) {
      if (!(pending.selections.get(question.id) instanceof Set)) {
        pending.selections.set(question.id, new Set());
      }
      const selected = pending.selections.get(question.id);
      if (selected.has(value.s)) selected.delete(value.s);
      else selected.add(value.s);
      await this.#notify(pending, `📝 当前选择：\n${pending.summaryText()}`);
      return;
    }

    pending.selections.set(question.id, value.s);
    if (!pending.isSettledByCards()) {
      await this.#notify(pending, `📝 已记录，当前选择：\n${pending.summaryText()}`);
      return;
    }
    await this.#trySubmit(pending);
  }

  async #trySubmit(pending) {
    if (!pending.isSettledByCards()) return;
    this.#status.answersSubmitted += 1;
    let receipt;
    try {
      receipt = await this.#respond(pending.rpcId, { ok: true, value: pending.answerPayload() });
    } catch (error) {
      this.#status.lastError = error?.message ?? String(error);
      await this.#notify(pending, '⚠️ 应答发送失败，请稍后在卡片上重试或改用 DeepSeek Harness 网页作答。');
      return;
    }
    if (receipt?.accepted === true) {
      this.#status.answersAccepted += 1;
      this.#pending.delete(pending.rpcId);
      await this.#notify(pending, `✅ 已收到你的选择：\n${pending.summaryText()}`);
      return;
    }
    if (receipt?.reason === 'not-pending') {
      this.#pending.delete(pending.rpcId);
      await this.#notify(pending, 'ℹ️ 该提问已处理（可能已在 DeepSeek Harness 网页中回答）。');
      return;
    }
    await this.#notify(pending, '⚠️ 应答被 DeepSeek Harness 拒绝，请改用网页作答。');
  }

  async #respond(rpcId, result) {
    const response = await this.#fetchImpl(new URL('/api/respond', this.#baseUrl), {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ type: 'client-response', rpcId, result }),
    });
    return response.json();
  }

  async #notify(pending, text) {
    for (const [appId, delivery] of pending.deliveries.entries()) {
      const bot = this.#bots.get(appId);
      if (!bot) continue;
      await this.#sendText(bot, delivery.receiveIdType, delivery.receiveId, text);
    }
  }

  async #sendText(bot, receiveIdType, receiveId, text) {
    try {
      await bot.client.im.v1.message.create({
        params: { receive_id_type: receiveIdType },
        data: {
          receive_id: receiveId,
          msg_type: 'text',
          content: JSON.stringify({ text }),
        },
      });
    } catch (error) {
      this.#logger.warn?.('[dsh-feishu] question relay failed to send a notice:', error?.message ?? error);
    }
  }

  async #deliverToBot(bot, pending) {
    const target = this.#resolveChatTarget(bot, pending.sessionId);
    if (!target) return;
    const buildCard = bot.preferCard10 ? () => card10(pending, bot.appId) : () => card20(pending, bot.appId);
    try {
      await this.#sendCard(bot, target, buildCard());
    } catch (error) {
      // Only a rejection of the cardkit 2.0 schema itself (HTTP 400 from the
      // card API) means "tenant cannot render 2.0"; rate limits, network
      // failures, and bad receive ids must not flip the preference.
      if (!bot.preferCard10 && error?.response?.status === 400) {
        this.#logger.warn?.('[dsh-feishu] question card 2.0 rejected, falling back to 1.0:', error?.message ?? error);
        bot.preferCard10 = true;
        await this.#sendCard(bot, target, card10(pending, bot.appId));
      } else {
        throw error;
      }
    }
    pending.deliveries.set(bot.appId, target);
    this.#status.cardsDelivered += 1;
  }

  async #sendCard(bot, target, card) {
    const response = await bot.client.im.v1.message.create({
      params: { receive_id_type: target.receiveIdType },
      data: {
        receive_id: target.receiveId,
        msg_type: 'interactive',
        content: JSON.stringify(card),
      },
    });
    if (response?.code && response.code !== 0) {
      throw new Error(`Feishu message.create failed: ${response.msg || response.code}`);
    }
  }

  /**
   * Prefer the Feishu conversation bound to the asking session (its state
   * store maps `p2p:<open_id>` / `group:<chat_id>` -> session id). Sessions
   * started outside Feishu fall back to the bot owners' direct chats.
   */
  #resolveChatTarget(bot, sessionId) {
    let snapshot;
    try {
      snapshot = bot.state?.snapshot?.();
    } catch {
      snapshot = null;
    }
    for (const [key, boundSessionId] of Object.entries(snapshot?.sessions ?? {})) {
      if (boundSessionId !== sessionId) continue;
      if (key.startsWith('p2p:')) return { receiveIdType: 'open_id', receiveId: key.slice(4) };
      if (key.startsWith('group:')) return { receiveIdType: 'chat_id', receiveId: key.slice(6) };
    }
    const owner = bot.owners.values().next().value;
    return owner ? { receiveIdType: 'open_id', receiveId: owner } : null;
  }

  async #handleFrame(envelope) {
    const payload = envelope?.payload;
    if (payload?.type === 'question/resolved') {
      const pending = this.#pending.get(payload.questionRpcId);
      if (!pending) return;
      this.#pending.delete(payload.questionRpcId);
      const outcome = payload.outcome === 'answered' ? '已在别处回答' : '已取消';
      await this.#notify(pending, `ℹ️ 提问已关闭（${outcome}）。`);
      return;
    }
    if (payload?.type !== 'question/requested') return;
    const rpcId = envelope.rpcId;
    const questions = Array.isArray(payload.questions) ? payload.questions : [];
    if (!rpcId || !payload.sessionId || questions.length === 0) return;
    this.#status.questionsReceived += 1;
    if (this.#pending.has(rpcId)) return; // stream replay of a question we already hold
    const pending = new PendingQuestion(rpcId, payload.sessionId, questions);
    this.#pending.set(rpcId, pending);
    // With no bot attached yet the pending entry stays: a later attachBot
    // delivers it, question/resolved cleans it up, and close() cancels it.
    const outcomes = await Promise.allSettled([...this.#bots.values()].map((bot) => this.#deliverToBot(bot, pending)));
    for (const outcome of outcomes) {
      if (outcome.status === 'rejected') {
        this.#status.cardFailures += 1;
        this.#logger.warn?.('[dsh-feishu] question card delivery failed:', outcome.reason?.message ?? outcome.reason);
      }
    }
  }

  #sleep(ms) {
    return new Promise((resolve) => {
      this.#sleepResolve = resolve;
      this.#sleepTimer = setTimeout(() => {
        this.#sleepTimer = null;
        this.#sleepResolve = null;
        resolve();
      }, ms);
      // Never hold the process open: the relay is a background helper.
      this.#sleepTimer.unref?.();
    });
  }

  async #loop() {
    let backoff = this.#reconnectDelayMs;
    while (!this.#closed) {
      let connectedOnce = false;
      try {
        await new Promise((resolve) => {
          const url = new URL('/api/events.mux', this.#baseUrl);
          const socket = new this.#WebSocketImpl(url.href.replace(/^http/, 'ws'));
          let opened = false;
          let settled = false;
          let openTimer = null;
          const settle = () => {
            if (settled) return;
            settled = true;
            if (openTimer !== null) clearTimeout(openTimer);
            resolve();
          };
          openTimer = setTimeout(() => {
            if (!opened) {
              try { socket.close(); } catch { /* not open yet */ }
              settle();
            }
          }, this.#openTimeoutMs);
          openTimer.unref?.();
          socket.onopen = () => {
            opened = true;
            connectedOnce = true;
            this.#status.connected = true;
            this.#status.lastError = null;
          };
          socket.onmessage = (event) => {
            let envelope;
            try {
              envelope = JSON.parse(typeof event.data === 'string' ? event.data : String(event.data));
            } catch {
              return;
            }
            this.#handleFrame(envelope).catch((error) => {
              this.#logger.warn?.('[dsh-feishu] question relay frame handling failed:', error?.message ?? error);
            });
          };
          socket.onclose = () => {
            if (opened) this.#logger.info?.('[dsh-feishu] question relay stream closed, reconnecting');
            settle();
          };
          socket.onerror = () => { /* onclose follows; nothing to do here */ };
          this.#socket = socket;
        });
      } catch (error) {
        this.#status.lastError = error?.message ?? String(error);
      }
      this.#status.connected = false;
      this.#socket = null;
      if (this.#closed) break;
      if (!connectedOnce) {
        // First-attempt failures are routine during Host startup; keep them quiet.
        this.#status.lastError ??= 'mux stream unavailable';
        // Exponential backoff while the stream stays unavailable, so a long
        // Host outage does not get probed at full pace.
        const delay = backoff;
        backoff = Math.min(backoff * 2, MAX_RECONNECT_DELAY_MS);
        await this.#sleep(delay);
      } else {
        backoff = this.#reconnectDelayMs;
        await this.#sleep(this.#reconnectDelayMs);
      }
    }
  }
}
