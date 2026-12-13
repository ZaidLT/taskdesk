// An ACP agent (provider kind `acp`, here Kiro) under the relay on a shared server, like agy (agyreattach.test.ts):
// its turn starts with the wrapper's --relay, a restart of the service attaches again and the same prompt's answer
// ends the turn, and a relay that is gone (attach exit 75) falls back to resuming the session.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { until } from './testuntil.ts';

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'td-acp-reattach-'));
const data = path.join(dir, 'data');
const log = path.join(dir, 'log');
const work = path.join(dir, 'work');
for (const d of [data, log, work]) fs.mkdirSync(d);
process.env.TASKDESK_DATA = data;
process.env.HOME = dir;
process.env.TASKDESK_PEOPLE_HOME = log;
process.env.TASKDESK_MODE = 'server';
process.env.TASKDESK_ACCOUNT_USAGE = 'off';
delete process.env.TASKDESK_RELAY;

fs.writeFileSync(path.join(dir, 'sudo'), `#!/bin/bash\n[ "$1" = -n ] || exit 1\nshift\nexec "$@"\n`, { mode: 0o755 });
const relayFile = path.join(dir, 'taskdesk-relay.mjs');
fs.writeFileSync(relayFile, '');

// A fake ACP agent: answers initialize (it can resume), session/new, session/resume and session/prompt; logs prompts.
const fakeAgent = path.join(dir, 'fake-agent.mjs');
fs.writeFileSync(
  fakeAgent,
  `import fs from 'node:fs';
import readline from 'node:readline';
const L = process.env.FAKE_LOG;
const out = (m) => process.stdout.write(JSON.stringify(m) + '\\n');
readline.createInterface({ input: process.stdin }).on('line', (line) => {
  const m = JSON.parse(line);
  if (m.method === 'initialize') out({ jsonrpc: '2.0', id: m.id, result: { protocolVersion: 1, agentCapabilities: { sessionCapabilities: { resume: {} } } } });
  else if (m.method === 'session/new') out({ jsonrpc: '2.0', id: m.id, result: { sessionId: 'kiro-new' } });
  else if (m.method === 'session/resume') out({ jsonrpc: '2.0', id: m.id, result: {} });
  else if (m.method === 'session/prompt') {
    const text = (m.params.prompt || []).map((p) => p.text || '').join('');
    fs.appendFileSync(L + '/prompts', JSON.stringify({ sessionId: m.params.sessionId, text }) + '\\n');
    if (text.includes('hold until restart')) {
      fs.writeFileSync(L + '/held', JSON.stringify({ id: m.id, sessionId: m.params.sessionId }));
      return;
    }
    if (text.includes('Reply with the JSON object only')) out({ jsonrpc: '2.0', method: 'session/update', params: { update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: '{"action":"escalate","reason":"done"}' } } } });
    else out({ jsonrpc: '2.0', method: 'session/update', params: { sessionId: m.params.sessionId, update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'Kiro answered.' } } } });
    out({ jsonrpc: '2.0', id: m.id, result: { stopReason: 'end_turn' } });
  } else if (m.id !== undefined) out({ jsonrpc: '2.0', id: m.id, result: {} });
});
`,
);
// What the relay still has after the restart: the rest of the interrupted prompt and its answer.
const fakeAttach = path.join(dir, 'fake-attach.mjs');
fs.writeFileSync(
  fakeAttach,
  `import fs from 'node:fs';
const out = (m) => process.stdout.write(JSON.stringify(m) + '\\n');
const file = process.env.FAKE_LOG + '/held';
const { id, sessionId, text } = fs.existsSync(file) ? JSON.parse(fs.readFileSync(file, 'utf8')) : { id: 4, sessionId: 'kiro-1', text: 'Finished after the restart.' };
out({ jsonrpc: '2.0', method: 'session/update', params: { sessionId, update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text } } } });
out({ jsonrpc: '2.0', id, result: { stopReason: 'end_turn' } });
process.stdin.resume();
`,
);

// A fake taskdesk-as that has --relay for acp-* (its usage text names (relay-modes) and (relay-acp)). `attach` runs the
// fake relay content, or fails like a gone unit when $L/gone exists.
fs.writeFileSync(
  path.join(dir, 'taskdesk-as'),
  `#!/bin/bash
# --relay is for the modes claude, codex, agy and acp-* (relay-modes) (relay-acp)
L='${log}'
cmd=$1; shift
if [ "$cmd" = attach ]; then
  echo "attach $*" >> "$L/calls"
  if [ -e "$L/gone" ]; then echo "taskdesk-relay: the session is gone" >&2; exit 75; fi
  FAKE_LOG=$L exec '${process.execPath}' '${fakeAttach}'
fi
if [ "$cmd" = stop ] || [ "$cmd" = status ]; then echo "$cmd $*" >> "$L/calls"; exit 0; fi
echo "start $*" >> "$L/calls"
user=$1 mode=$2 unit=$3; shift 3
while [ $# -gt 0 ] && [ "$1" != -- ]; do shift; done
[ "$1" = -- ] && shift
FAKE_LOG=$L exec '${process.execPath}' '${fakeAgent}'
`,
  { mode: 0o755 },
);
process.env.TASKDESK_RUNAS_SUDO = path.join(dir, 'sudo');
process.env.TASKDESK_RUNAS_WRAPPER = path.join(dir, 'taskdesk-as');
process.env.TASKDESK_RUNAS_RELAY = relayFile;

const person = (id: string, name: string) => ({ id, name, logins: [`${id}@example.com`], linuxUser: `td-${id}`, admin: true, git: { name, email: `${id}@example.com` }, gateway: { port: 1 }, accountOrder: [], allowAgentWake: 'notify' });
fs.writeFileSync(path.join(data, 'people.json'), JSON.stringify({ people: [person('sam', 'Sam')] }));
fs.writeFileSync(path.join(data, 'settings.json'), JSON.stringify({ name: 'Server' }));
fs.writeFileSync(path.join(data, 'providers.json'), JSON.stringify([{ id: 'kiro', kind: 'acp', agent: 'kiro', name: 'Kiro', models: [''] }]));

const store = await import('./store.ts');
const { recover, send } = await import('./runner.ts');
const { unitForTask } = await import('./runas.ts');
process.on('exit', () => fs.rmSync(dir, { recursive: true, force: true }));

const calls = () => (fs.existsSync(path.join(log, 'calls')) ? fs.readFileSync(path.join(log, 'calls'), 'utf8') : '');
const newTask = () => store.createTask({ prompt: 'fix it', cwd: work, model: '', provider: 'kiro', owner: 'sam', createdBy: { kind: 'person', person: 'sam' } });

test('an ACP agent turn starts under the relay where the wrapper has it for acp-*', async () => {
  const t = newTask();
  await send(t.id, 'hello', 'continue', 'person', undefined, { person: 'sam' });
  await until('the turn ended', () => !store.getTask(t.id)?.busy && store.getEvents(t.id).some((e) => e.kind === 'assistant' && e.text.includes('Kiro answered.')), 20_000);
  const start = calls().split('\n').find((l) => l.startsWith(`start td-sam acp-kiro ${unitForTask(t.id)}`));
  assert.ok(start, calls());
  assert.match(start!, / --relay /);
});

const snapOf = (unit: string) => ({
  unit,
  offset: 100,
  pending: [],
  at: Date.now(),
  run: { mode: 'continue', fresh: false, scheduled: false, person: 'sam', tools: [], toolEvents: [], unread: [], outcome: { ask: null, done: null, lastText: '', error: null, aborted: false, limit: null } },
  engine: { kind: 'acp', agent: 'kiro', sessionId: 'kiro-1', promptId: 4, nextId: 5, text: '', servers: ['taskdesk'] },
});

test('recover: an ACP agent turn under the relay is attached again and ends with the same prompt', async () => {
  const t = newTask();
  const unit = unitForTask(t.id);
  store.updateTask(t.id, { busy: true, status: 'working', sessionId: 'kiro-1', sessionProvider: 'kiro', relay: snapOf(unit) as never });
  recover();
  await until('the reattached turn ended', () => !store.getTask(t.id)?.busy && store.getEvents(t.id).some((e) => e.kind === 'assistant' && e.text.includes('Finished after the restart.')), 20_000, { detail: () => calls() + JSON.stringify(store.getEvents(t.id).map((e) => [e.kind, (e as { text?: string }).text?.slice(0, 120)])) + ' busy=' + store.getTask(t.id)?.busy });
  assert.ok(calls().includes(`attach ${unit} 100`), calls());
  assert.deepEqual(store.getEvents(t.id).filter((e) => e.kind === 'error'), []);
});

// Detach in a separate process so its in-memory job map cannot survive into recover().
async function recoverJob(fresh: boolean, text: string) {
  const t = newTask();
  const job = { id: 'watch', cron: '0 * * * *', prompt: 'hold until restart', nextRunAt: Date.now() + 3600000, failures: 2, fresh };
  store.updateTask(t.id, { status: 'input', pending: null, workflow: { jobs: [job] } });
  store.flushTasks();
  const held = path.join(log, 'held');
  execFileSync(process.execPath, ['--input-type=module', '-e', `
    import fs from 'node:fs';
    import { runJobNow, drain } from './runner.ts';
    import { until } from './testuntil.ts';
    const error = runJobNow(${JSON.stringify(t.id)}, 'watch');
    if (error) throw new Error(error);
    await until('the scheduled prompt', () => fs.existsSync(${JSON.stringify(held)}), 20_000);
    if ((await drain(5000)).detached !== 1) throw new Error('job did not detach');
    process.exit(0);
  `], { cwd: import.meta.dirname, timeout: 30_000 });
  const tasks: typeof t[] = JSON.parse(fs.readFileSync(path.join(data, 'tasks.json'), 'utf8'));
  const saved = tasks.find((task) => task.id === t.id);
  assert.ok(saved?.relay?.run.scheduled);
  store.updateTask(t.id, saved);
  fs.writeFileSync(held, JSON.stringify({ ...JSON.parse(fs.readFileSync(held, 'utf8')), text }));
  try {
    recover();
    await until('the scheduled reply', () => !t.busy && store.rawEvents(t.id).some((e) => e.kind === 'assistant' && e.text === text), 20_000);
    return { task: t, job: t.workflow!.jobs[0] };
  } finally {
    fs.rmSync(held, { force: true });
  }
}

test('recover: a third failed scheduled run pauses its job and asks once', async () => {
  const { task, job } = await recoverJob(false, 'Failed: no access.');
  assert.equal(job.failures, 3);
  assert.ok(job.paused);
  assert.equal(job.last?.end, 'failed');
  assert.equal(task.pending, 'ask');
  assert.equal(store.getEvents(task.id).filter((e) => e.kind === 'ask').length, 1);
});

test('recover: a quiet fresh run clears prior failures and counts once', async () => {
  const { job } = await recoverJob(true, 'Quiet: nothing new.');
  assert.equal(job.failures, 0);
  assert.equal(job.last?.end, 'quiet');
  assert.equal(job.tally?.quiet, 1);
});

test('recover: an ACP agent whose relay is gone resumes its session instead', async () => {
  fs.writeFileSync(path.join(log, 'gone'), '');
  fs.rmSync(path.join(log, 'prompts'), { force: true });
  const t = newTask();
  store.updateTask(t.id, { busy: true, status: 'working', sessionId: 'kiro-1', sessionProvider: 'kiro', relay: snapOf(unitForTask(t.id)) as never });
  recover();
  await until('the resumed turn ended', () => !store.getTask(t.id)?.busy && store.getEvents(t.id).some((e) => e.kind === 'assistant' && e.text.includes('Kiro answered.')), 20_000);
  const prompts = fs.readFileSync(path.join(log, 'prompts'), 'utf8').trim().split('\n').map((l) => JSON.parse(l) as { sessionId: string; text: string });
  assert.ok(prompts.some((p) => p.sessionId === 'kiro-1' && /restarted while you were working/.test(p.text)), JSON.stringify(prompts));
  assert.deepEqual(store.getEvents(t.id).filter((e) => e.kind === 'error'), []);
});
