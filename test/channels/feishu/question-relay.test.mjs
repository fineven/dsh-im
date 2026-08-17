import assert from 'node:assert/strict';
import test from 'node:test';
import { FeishuQuestionRelay } from '../../../src/channels/feishu/question-relay.mjs';

class FakeWebSocket {
  static instances = [];

  constructor(url) {
    this.url = url;
    this.sent = [];
    this.closed = false;
    FakeWebSocket.instances.push(this);
  }

  open() {
    this.onopen?.();
  }

  receive(payload) {
    this.onmessage?.({ data: JSON.stringify(payload) });
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    this.onclose?.();
  }

  send(data) {
    this.sent.push(data);
  }
}

function fakeLarkClient({ rejectFirstCard20 = false } = {}) {
  const sent = [];
  let card20Rejected = false;
  return {
    sent,
    im: {
      v1: {
        message: {
          async create({ params, data }) {
            const record = {
              receiveIdType: params.receive_id_type,
              receiveId: data.receive_id,
              msgType: data.msg_type,
              card: JSON.parse(data.content),
            };
            sent.push(record);
            if (rejectFirstCard20 && !card20Rejected && record.card.schema === '2.0') {
              card20Rejected = true;
              const error = new Error('Request failed with status code 400');
              error.response = { status: 400 };
              throw error;
            }
            return { code: 0, data: { message_id: `om_${sent.length}` } };
          },
        },
      },
    },
  };
}

function relayHarness({ receipts } = {}) {
  const calls = [];
  const queue = receipts ? [...receipts] : null;
  const fetchImpl = async (url, init) => {
    const body = JSON.parse(init.body);
    calls.push({ url: String(url), body });
    const receipt = queue ? queue.shift() : { accepted: true };
    return {
      json: async () => {
        if (receipt?.jsonThrows) throw new Error('invalid json');
        return receipt ?? { accepted: true };
      },
    };
  };
  FakeWebSocket.instances.length = 0;
  const relay = new FeishuQuestionRelay({
    baseUrl: 'http://127.0.0.1:3080',
    logger: { info() {}, warn() {}, error() {} },
    WebSocketImpl: FakeWebSocket,
    fetchImpl,
    reconnectDelayMs: 5,
    openTimeoutMs: 1000,
  });
  return { relay, calls };
}

const QUESTION_REQUEST = (rpcId = 'q-1', sessionId = 'session-1') => ({
  type: 'server-request',
  rpcId,
  method: 'question/requested',
  payload: {
    type: 'question/requested',
    sessionId,
    questions: [{
      id: 'ask',
      question: '选一个方案',
      header: '确认',
      options: [
        { label: '方案A', description: '最简' },
        { label: '方案B', description: '最全' },
      ],
    }],
  },
});

const OWNER = { operator: { open_id: 'ou_owner' } };

function buttonEvent(appId, rpcId, questionId, selected, operatorOpenId = 'ou_owner') {
  return {
    operator: { open_id: operatorOpenId },
    action: { value: { b: appId, q: rpcId, a: questionId, s: selected } },
  };
}

test('delivers a question card to the bound Feishu chat and answers a button tap', async () => {
  const { relay, calls } = relayHarness();
  const client = fakeLarkClient();
  relay.attachBot({
    appId: 'cli_a',
    client,
    ownerOpenIds: ['ou_owner'],
    state: { snapshot: () => ({ sessions: { 'p2p:ou_owner': 'session-1' } }) },
  });
  relay.start();
  const socket = FakeWebSocket.instances[0];
  socket.open();
  socket.receive(QUESTION_REQUEST());
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(client.sent.length, 1);
  assert.equal(client.sent[0].receiveIdType, 'open_id');
  assert.equal(client.sent[0].receiveId, 'ou_owner');
  assert.equal(client.sent[0].card.schema, '2.0');

  await relay.handleCardAction({ ...OWNER, action: { value: { b: 'cli_a', q: 'q-1', a: 'ask', s: '方案A' } } });
  assert.equal(calls.length, 1);
  assert.equal(calls[0].url, 'http://127.0.0.1:3080/api/respond');
  assert.equal(calls[0].body.rpcId, 'q-1');
  assert.deepEqual(calls[0].body.result.value.answer.answers, [
    { id: 'ask', selected: ['方案A'] },
  ]);
  // one confirmation notice after the card
  assert.equal(client.sent.length, 2);
  assert.match(client.sent[1].card.text, /已收到你的选择/);

  await relay.close();
});

test('falls back to card 1.0 when cardkit 2.0 is rejected and remembers the choice', async () => {
  const { relay } = relayHarness();
  const client = fakeLarkClient({ rejectFirstCard20: true });
  relay.attachBot({ appId: 'cli_a', client, ownerOpenIds: ['ou_owner'], state: { snapshot: () => ({}) } });
  relay.start();
  const socket = FakeWebSocket.instances[0];
  socket.open();
  socket.receive(QUESTION_REQUEST('q-1', 'session-1'));
  await new Promise((resolve) => setImmediate(resolve));
  socket.receive(QUESTION_REQUEST('q-2', 'session-1'));
  await new Promise((resolve) => setImmediate(resolve));
  const interactive = client.sent.filter((item) => item.msgType === 'interactive');
  const card20Attempts = interactive.filter((item) => item.card.schema === '2.0');
  const card10Sends = interactive.filter((item) => item.card.config?.wide_screen_mode === true);
  assert.equal(card20Attempts.length, 1); // attempted once, rejected
  assert.equal(card10Sends.length, 2); // fallback for q-1, direct 1.0 for q-2
  await relay.close();
});

test('multi-select toggles, confirms, and submits every answer together', async () => {
  const { relay, calls } = relayHarness();
  const client = fakeLarkClient();
  relay.attachBot({ appId: 'cli_a', client, ownerOpenIds: ['ou_owner'], state: { snapshot: () => ({}) } });
  relay.start();
  const socket = FakeWebSocket.instances[0];
  socket.open();
  socket.receive({
    type: 'server-request',
    rpcId: 'q-ms',
    method: 'question/requested',
    payload: {
      type: 'question/requested',
      sessionId: 'session-ms',
      questions: [
        { id: 'multi', question: '选多个', multiSelect: true, options: [{ label: '甲' }, { label: '乙' }] },
        { id: 'single', question: '选一个', options: [{ label: '丙' }, { label: '丁' }] },
      ],
    },
  });
  await new Promise((resolve) => setImmediate(resolve));

  await relay.handleCardAction(buttonEvent('cli_a', 'q-ms', 'multi', '甲'));
  await relay.handleCardAction(buttonEvent('cli_a', 'q-ms', 'multi', '乙'));
  await relay.handleCardAction(buttonEvent('cli_a', 'q-ms', 'multi', '甲')); // toggle off
  assert.equal(calls.length, 0); // nothing submitted yet
  await relay.handleCardAction(buttonEvent('cli_a', 'q-ms', 'single', '丁'));
  assert.equal(calls.length, 0); // multi not confirmed yet
  await relay.handleCardAction(buttonEvent('cli_a', 'q-ms', 'multi', '__multi_select_done__'));
  assert.equal(calls.length, 1);
  assert.deepEqual(calls[0].body.result.value.answer.answers, [
    { id: 'multi', selected: ['乙'] },
    { id: 'single', selected: ['丁'] },
  ]);
  await relay.close();
});

test('late or unauthorized card actions never reach /api/respond', async () => {
  const { relay, calls } = relayHarness();
  const client = fakeLarkClient();
  relay.attachBot({ appId: 'cli_a', client, ownerOpenIds: ['ou_owner'], state: { snapshot: () => ({}) } });
  relay.start();
  const socket = FakeWebSocket.instances[0];
  socket.open();
  socket.receive(QUESTION_REQUEST());
  await new Promise((resolve) => setImmediate(resolve));

  await relay.handleCardAction(buttonEvent('cli_a', 'q-1', 'ask', '方案A', 'ou_stranger'));
  assert.equal(relay.status.unauthorizedActions, 1);
  await relay.handleCardAction(buttonEvent('cli_other', 'q-1', 'ask', '方案A'));
  assert.equal(calls.length, 0);

  // resolve elsewhere, then a late tap is ignored without a request
  socket.receive({
    type: 'server-request',
    rpcId: 'q-1-r',
    method: 'question/resolved',
    payload: { type: 'question/resolved', sessionId: 'session-1', questionRpcId: 'q-1', outcome: 'answered' },
  });
  await new Promise((resolve) => setImmediate(resolve));
  await relay.handleCardAction(buttonEvent('cli_a', 'q-1', 'ask', '方案A'));
  assert.equal(calls.length, 0);
  const notices = client.sent.filter((item) => item.card.text);
  assert.ok(notices.some((item) => /提问已关闭/.test(item.card.text)));
  await relay.close();
});

test('a rejected answer receipt surfaces a hint instead of losing the question', async () => {
  const { relay, calls } = relayHarness({ receipts: [{ accepted: false, reason: 'not-pending' }] });
  const client = fakeLarkClient();
  relay.attachBot({ appId: 'cli_a', client, ownerOpenIds: ['ou_owner'], state: { snapshot: () => ({}) } });
  relay.start();
  const socket = FakeWebSocket.instances[0];
  socket.open();
  socket.receive(QUESTION_REQUEST());
  await new Promise((resolve) => setImmediate(resolve));

  await relay.handleCardAction(buttonEvent('cli_a', 'q-1', 'ask', '方案B'));
  assert.equal(calls.length, 1);
  const notices = client.sent.filter((item) => item.card.text);
  assert.ok(notices.some((item) => /已处理/.test(item.card.text)));
  await relay.close();
});

test('bots attached after the question arrives still receive the card', async () => {
  const { relay } = relayHarness();
  const lateClient = fakeLarkClient();
  relay.start();
  const socket = FakeWebSocket.instances[0];
  socket.open();
  socket.receive(QUESTION_REQUEST());
  await new Promise((resolve) => setImmediate(resolve));

  relay.attachBot({ appId: 'cli_late', client: lateClient, ownerOpenIds: ['ou_owner'], state: { snapshot: () => ({}) } });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(lateClient.sent.filter((item) => item.card.body || item.card.elements).length, 1);
  await relay.close();
});

test('close forgets pending questions without cancelling them remotely', async () => {
  const { relay, calls } = relayHarness();
  const client = fakeLarkClient();
  relay.attachBot({ appId: 'cli_a', client, ownerOpenIds: ['ou_owner'], state: { snapshot: () => ({}) } });
  relay.start();
  const socket = FakeWebSocket.instances[0];
  socket.open();
  socket.receive(QUESTION_REQUEST());
  await new Promise((resolve) => setImmediate(resolve));

  await relay.close();
  // The questions belong to the session, not the relay: a plugin reload must
  // not cancel cards the Web UI is still showing.
  assert.equal(calls.length, 0);
  assert.equal(socket.closed, true);
});

test('group-bound sessions answer into the group chat', async () => {
  const { relay } = relayHarness();
  const client = fakeLarkClient();
  relay.attachBot({
    appId: 'cli_a',
    client,
    ownerOpenIds: ['ou_owner'],
    state: { snapshot: () => ({ sessions: { 'group:oc_group': 'session-1' } }) },
  });
  relay.start();
  const socket = FakeWebSocket.instances[0];
  socket.open();
  socket.receive(QUESTION_REQUEST());
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(client.sent[0].receiveIdType, 'chat_id');
  assert.equal(client.sent[0].receiveId, 'oc_group');
  await relay.close();
});

test('a stream replay of the same question does not resend cards', async () => {
  const { relay } = relayHarness();
  const client = fakeLarkClient();
  relay.attachBot({ appId: 'cli_a', client, ownerOpenIds: ['ou_owner'], state: { snapshot: () => ({}) } });
  relay.start();
  const socket = FakeWebSocket.instances[0];
  socket.open();
  socket.receive(QUESTION_REQUEST());
  await new Promise((resolve) => setImmediate(resolve));
  const delivered = relay.status.cardsDelivered;

  // The stream replays every still-pending question on reconnect.
  socket.close();
  await new Promise((resolve) => setTimeout(resolve, 30)); // reconnect delay is 5ms
  const socket2 = FakeWebSocket.instances.at(-1);
  socket2.open();
  socket2.receive(QUESTION_REQUEST());
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(relay.status.cardsDelivered, delivered);
  assert.equal(client.sent.filter((item) => item.msgType === 'interactive').length, 1);
  await relay.close();
});

test('an empty multi-select confirmation is rejected with a hint', async () => {
  const { relay } = relayHarness();
  const client = fakeLarkClient();
  relay.attachBot({ appId: 'cli_a', client, ownerOpenIds: ['ou_owner'], state: { snapshot: () => ({}) } });
  relay.start();
  const socket = FakeWebSocket.instances[0];
  socket.open();
  socket.receive({
    type: 'server-request', rpcId: 'q-m', method: 'question/requested',
    payload: {
      type: 'question/requested', sessionId: 'session-m',
      questions: [{ id: 'multi', question: '选多个', multiSelect: true, options: [{ label: '甲' }, { label: '乙' }] }],
    },
  });
  await new Promise((resolve) => setImmediate(resolve));

  await relay.handleCardAction(buttonEvent('cli_a', 'q-m', 'multi', '甲'));
  await relay.handleCardAction(buttonEvent('cli_a', 'q-m', 'multi', '甲')); // toggle off -> empty set
  await relay.handleCardAction(buttonEvent('cli_a', 'q-m', 'multi', '__multi_select_done__'));
  const notices = client.sent.filter((item) => item.card.text);
  assert.ok(notices.some((item) => /至少需要选择一项/.test(item.card.text)));
  assert.equal(relay.status.answersSubmitted, 0); // never submitted an empty set
  await relay.close();
});

test('a batch containing an option-less question never submits from cards', async () => {
  const { relay, calls } = relayHarness();
  const client = fakeLarkClient();
  relay.attachBot({ appId: 'cli_a', client, ownerOpenIds: ['ou_owner'], state: { snapshot: () => ({}) } });
  relay.start();
  const socket = FakeWebSocket.instances[0];
  socket.open();
  socket.receive({
    type: 'server-request', rpcId: 'q-open', method: 'question/requested',
    payload: {
      type: 'question/requested', sessionId: 'session-open',
      questions: [
        { id: 'open', question: '说说你的想法' }, // no options
        { id: 'choice', question: '选一个', options: [{ label: '丙' }, { label: '丁' }] },
      ],
    },
  });
  await new Promise((resolve) => setImmediate(resolve));

  await relay.handleCardAction(buttonEvent('cli_a', 'q-open', 'choice', '丙'));
  assert.equal(calls.length, 0); // the open question keeps the batch off the wire
  const card = client.sent.find((item) => item.msgType === 'interactive');
  assert.match(JSON.stringify(card.card), /没有预置选项/); // the card says so
  await relay.close();
});

test('a forged option label is ignored without polluting the answer state', async () => {
  const { relay, calls } = relayHarness();
  const client = fakeLarkClient();
  relay.attachBot({ appId: 'cli_a', client, ownerOpenIds: ['ou_owner'], state: { snapshot: () => ({}) } });
  relay.start();
  const socket = FakeWebSocket.instances[0];
  socket.open();
  socket.receive(QUESTION_REQUEST());
  await new Promise((resolve) => setImmediate(resolve));

  await relay.handleCardAction(buttonEvent('cli_a', 'q-1', 'ask', '不存在的选项'));
  assert.equal(calls.length, 0);
  // A later legitimate tap still answers cleanly.
  await relay.handleCardAction(buttonEvent('cli_a', 'q-1', 'ask', '方案A'));
  assert.equal(calls.length, 1);
  assert.deepEqual(calls[0].body.result.value.answer.answers, [{ id: 'ask', selected: ['方案A'] }]);
  await relay.close();
});

test('delivery failures beyond card-400 do not flip the card preference', async () => {
  const { relay } = relayHarness();
  let callsToSend = 0;
  const client = {
    im: { v1: { message: {
      async create() {
        callsToSend += 1;
        const error = new Error('Request failed with status code 429');
        error.response = { status: 429 };
        throw error;
      },
    } } },
  };
  relay.attachBot({ appId: 'cli_a', client, ownerOpenIds: ['ou_owner'], state: { snapshot: () => ({}) } });
  relay.start();
  const socket = FakeWebSocket.instances[0];
  socket.open();
  socket.receive(QUESTION_REQUEST());
  await new Promise((resolve) => setImmediate(resolve));
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(callsToSend, 1); // no 1.0 retry after a 429
  assert.equal(relay.status.cardFailures, 1);
  await relay.close();
});

test('a fetch that fails mid-answer surfaces a retry hint', async () => {
  const { relay, calls } = relayHarness({ receipts: [{ jsonThrows: true }] });
  const client = fakeLarkClient();
  relay.attachBot({ appId: 'cli_a', client, ownerOpenIds: ['ou_owner'], state: { snapshot: () => ({}) } });
  relay.start();
  const socket = FakeWebSocket.instances[0];
  socket.open();
  socket.receive(QUESTION_REQUEST());
  await new Promise((resolve) => setImmediate(resolve));

  await relay.handleCardAction(buttonEvent('cli_a', 'q-1', 'ask', '方案A'));
  assert.equal(calls.length, 1); // the attempt happened
  const notices = client.sent.filter((item) => item.card.text);
  assert.ok(notices.some((item) => /应答发送失败/.test(item.card.text)));
  // The question stays pending, so a retry tap can succeed later.
  await relay.handleCardAction(buttonEvent('cli_a', 'q-1', 'ask', '方案B'));
  assert.equal(calls.length, 2);
  await relay.close();
});

test('the relay never sends upstream on the downlink-only stream', async () => {
  const { relay } = relayHarness();
  relay.attachBot({ appId: 'cli_a', client: fakeLarkClient(), ownerOpenIds: ['ou_owner'], state: { snapshot: () => ({}) } });
  relay.start();
  const socket = FakeWebSocket.instances[0];
  socket.open();
  socket.receive(QUESTION_REQUEST());
  await new Promise((resolve) => setImmediate(resolve));
  await relay.handleCardAction(buttonEvent('cli_a', 'q-1', 'ask', '方案A'));
  await relay.close();
  for (const instance of FakeWebSocket.instances) {
    assert.equal(instance.sent.length, 0); // server closes any sender with 1008
  }
});
