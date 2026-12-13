// Run from a Taskdesk checkout with its dependencies installed. Node 22.18+ on macOS or Linux.
// node /path/to/relay-repro.mjs (one job) or add --with-sibling for a second, unrelated job.
// Exits 1 if the reattached run differs from the uninterrupted control.
// The scheduler, store, Node relay, detach and recover are upstream. The ACP agent and
// systemd/run-as wrapper are local fixtures. No account, external service or sudo needed.
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import readline from 'node:readline';
import { fileURLToPath, pathToFileURL } from 'node:url';

const self = fileURLToPath(import.meta.url);
const upstream = name => import(pathToFileURL(path.resolve('server', name + '.ts')).href);
const { until } = await upstream('testuntil');
const [, , phase, dir, answer, mode] = process.argv.filter(arg => arg !== '--with-sibling');
const file = name => path.join(dir, name);
const exists = name => fs.existsSync(file(name));
const mark = name => fs.writeFileSync(file(name), '');
const read = name => JSON.parse(fs.readFileSync(file(name), 'utf8'));
const write = (name, data) => fs.writeFileSync(file(name), JSON.stringify(data));
const output = answer === 'failure' ? 'Failed: source is offline.' : 'Quiet: nothing new.';

if (phase === 'agent') {
  // Hold this one request across service processes, answering only on release.
  const send = msg => process.stdout.write(JSON.stringify({ jsonrpc: '2.0', ...msg }) + '\n');
  for await (const line of readline.createInterface({ input: process.stdin })) {
    const { id, method, params } = JSON.parse(line);
    if (method === 'session/prompt') {
      assert(!exists('prompt'), 'a second prompt was sent');
      write('prompt', { id, session: params.sessionId });
      await until('release of the prompt', () => exists('release'), 25000);
      send({ method: 'session/update', params: { sessionId: params.sessionId, update: {
        sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: output }
      } } });
      send({ id, result: { stopReason: 'end_turn' } });
    } else if (method === 'initialize') {
      send({ id, result: { protocolVersion: 1, agentCapabilities: { sessionCapabilities: { resume: {} } } } });
    } else if (method === 'session/new') send({ id, result: { sessionId: 'fixture-session' } });
    else if (id !== undefined) send({ id, result: {} });
  }
} else if (phase) {
  const store = await upstream('store');
  const { tick, drain, recover } = await upstream('runner');
  const { loadCare } = await upstream('care');
  const fresh = mode === 'fresh';
  if (phase !== 'recover') {
    const t = store.createTask({ prompt: 'check the source', cwd: file('work'), model: '', provider: 'kiro',
      owner: 'sam', createdBy: { kind: 'person', person: 'sam' } });
    write('task', t.id);
    const others = process.env.WITH_SIBLING === '1'
      ? [{ id: 'other', cron: '5 * * * *', prompt: 'other', nextRunAt: Date.now() + 3600000, failures: 1 }] : [];
    write('others', others);
    store.updateTask(t.id, { status: 'input', pending: null, workflow: { jobs: [...others,
      { id: 'watch', cron: '0 * * * *', prompt: 'check the source', nextRunAt: Date.now() - 1000,
        failures: 2, fresh, connectors: [] }] } });
    tick();
    await until('scheduled prompt', () => exists('prompt'), 12000, {
      detail: () => JSON.stringify(store.getEvents(t.id).map(e => [e.kind, e.kind === 'error' ? e.text : '']))
    });
    if (phase === 'detach') {
      const result = await drain(5000);
      assert.equal(result.detached, 1);
      store.flushTasks();
      const saved = read('data/tasks.json').find(x => x.id === t.id);
      assert.equal(saved.relay.run.scheduled, true);
      assert.equal(saved.relay.engine.promptId, read('prompt').id);
      assert.equal(saved.relay.engine.sessionId, read('prompt').session);
      assert(saved.relay.offset > 0);
      write('snapshot', { scheduled: saved.relay.run.scheduled, jobId: saved.relay.run.jobId ?? null,
        freshJobId: saved.freshRun?.jobId ?? null, offset: saved.relay.offset });
      process.exit(0);
    }
  } else {
    assert.equal(store.getTask(read('task')).relay.offset, read('snapshot').offset);
    recover();
    await until('attachment to the saved offset', () => exists('attached'));
    assert.equal(Number(fs.readFileSync(file('attached'), 'utf8')), read('snapshot').offset);
  }
  const id = read('task');
  mark('release');
  // A quiet finish is intentionally hidden from getEvents once the turn settles.
  const events = () => store.rawEvents(id);
  await until('completion of the original prompt', () => !store.getTask(id)?.busy &&
    events().some(e => e.kind === 'assistant' && e.text === output), 12000,
    { detail: () => JSON.stringify(events().map(e => [e.kind, e.kind === 'error' ? e.text : ''])) });
  const task = store.getTask(id);
  assert.deepEqual(task.workflow.jobs.slice(0, -1), read('others'));
  const job = task.workflow.jobs.at(-1);
  assert.equal(job.id, 'watch');
  assert.equal(job.tally.runs, 1);
  assert.equal(job.tally.checks, 1);
  assert.equal(events().filter(e => e.kind === 'assistant' && e.text === output).length, 1);
  assert.equal(events().filter(e => e.kind === 'error').length, 0);
  assert.equal(fs.readFileSync(file('starts'), 'utf8').trim().split('\n').length, 1);
  const care = loadCare('sam').failures.filter(f => f.task === id && f.job === 'watch').map(f => f.kind).sort();
  const result = { failures: job.failures, paused: !!job.paused, pending: task.pending,
    pauseCards: events().filter(e => e.kind === 'ask' && /failed 3 times in a row/.test(e.question)).length,
    last: job.last?.end ?? null, quiet: job.tally.quiet, care };
  // Bring the next scheduled time forward. Keep independent Care repair turns out of this tick.
  process.env.TASKDESK_CARE_REPAIR = 'off';
  mark('next/release');
  store.updateTask(id, { workflow: { jobs: [...task.workflow.jobs.slice(0, -1), { ...job, nextRunAt: Date.now() - 1000 }] } });
  const before = events().filter(e => e.kind === 'assistant').length;
  tick();
  if (!result.paused) {
    await until('the next due turn to finish', () => exists('next/prompt') && !store.getTask(id)?.busy &&
      events().filter(e => e.kind === 'assistant').length === before + 1, 12000);
    assert.equal(events().findLast(e => e.kind === 'assistant').text, 'Failed: source is offline.');
  }
  const next = store.getTask(id).workflow.jobs.at(-1);
  assert.deepEqual(store.getTask(id).workflow.jobs.slice(0, -1), read('others'));
  assert.equal(next.tally.runs, result.paused ? 1 : 2);
  assert.equal(exists('next/prompt'), !result.paused);
  write('outcome', { ...result, nextTick: { started: exists('next/prompt'), failures: next.failures,
    paused: !!next.paused, cards: events().filter(e => e.kind === 'ask' && /failed 3 times in a row/.test(e.question)).length } });
  process.exit(0);
} else {
  const node = process.execPath;
  const withSibling = process.argv.includes('--with-sibling');
  console.log('Jobs per task: ' + (withSibling ? 2 : 1));
  const run = async (mode, answer, restart) => {
    const d = fs.realpathSync(fs.mkdtempSync('/tmp/td-repro-'));
    const p = name => path.join(d, name);
    const json = (name, data) => fs.writeFileSync(p(name), JSON.stringify(data));
    const script = (name, code) => fs.writeFileSync(p(name), '#!/bin/bash\nset -eu\n' + code + '\n', { mode: 0o700 });
    for (const name of ['data', 'people', 'work', 'next']) fs.mkdirSync(p(name));
    json('data/people.json', { people: [{ id: 'sam', name: 'Sam', logins: ['sam@example.com'], linuxUser: 'td-sam',
      admin: true, git: { name: 'Sam', email: 'sam@example.com' }, gateway: { port: 1 }, accountOrder: [], allowAgentWake: 'notify' }] });
    json('data/settings.json', { name: 'Test server', careReports: 'off' });
    json('data/providers.json', [{ id: 'kiro', kind: 'acp', agent: 'kiro', name: 'Kiro', models: [''] }]);
    // The Node relay's CLI entry check needs a path without spaces.
    fs.copyFileSync('deploy/taskdesk-relay.mjs', p('relay.mjs'));
    const env = { HOME: d, PATH: process.env.PATH, TASKDESK_DATA: p('data'), TASKDESK_MODE: 'server', WITH_SIBLING: withSibling ? '1' : '0',
      TASKDESK_PEOPLE_HOME: p('people'), TASKDESK_ACCOUNT_USAGE: 'off', TASKDESK_RUNAS_SUDO: p('local'),
      TASKDESK_RUNAS_WRAPPER: p('wrapper'), TASKDESK_RUNAS_RELAY: p('relay.mjs'), RELAY_LINGER_MS: '500' };
    script('local', '[ "$1" = -n ] && shift\nexec "$@"');
    const attach = 'exec "' + node + '" "' + p('relay.mjs') + '" attach ';
    script('wrapper', [
      '# --relay (relay-modes) (relay-acp)',
      'cd "' + d + '"',
      'if [ "$1" = attach ]; then echo "$3" > attached; ' + attach + '"' + p('sock') + '" "$3"; fi',
      'if [ "$1" = start ] && [ "$3" = acp-kiro ]; then',
      '  if [ -e next/release ]; then ' + attach + '"' + p('next/sock') + '" 0; fi',
      '  echo "$4" >> starts',
      '  ' + attach + '"' + p('sock') + '" 0',
      'fi',
      'exit 0'
    ].join('\n'));
    const relays = [d, p('next')].map(root => spawn(node, [p('relay.mjs'), 'serve', path.join(root, 'sock'),
      '--', node, self, 'agent', root, root === d ? answer : 'failure', mode], { env, stdio: ['ignore', 'ignore', 'inherit'] }));
    try {
      await until('relay socket', () => {
        for (const relay of relays) assert.equal(relay.exitCode, null, 'relay exited before listening');
        return fs.existsSync(p('sock')) && fs.existsSync(p('next/sock'));
      }, 5000);
      for (const stage of restart ? ['detach', 'recover'] : ['control']) {
        const child = spawnSync(node, [self, stage, d, answer, mode], { env, timeout: 25000, encoding: 'utf8' });
        if (child.error || child.status !== 0) throw child.error ?? new Error(stage + '\n' + child.stdout + child.stderr);
      }
      const result = JSON.parse(fs.readFileSync(p('outcome'), 'utf8'));
      const snapshot = restart ? JSON.parse(fs.readFileSync(p('snapshot'), 'utf8')) : undefined;
      console.log(JSON.stringify({ mode, answer, restart, snapshot, result }));
      return result;
    } finally {
      for (const relay of relays) if (relay.exitCode === null) relay.kill('SIGTERM');
      await until('relay shutdown', () => relays.every(r => r.exitCode !== null || r.signalCode !== null), 4000);
      fs.rmSync(d, { recursive: true, force: true });
    }
  };
  let mismatches = 0;
  for (const mode of ['fresh', 'shared']) {
    for (const answer of ['failure', 'success']) {
      const control = await run(mode, answer, false);
      assert.deepEqual(control, answer === 'failure'
        ? { failures: 3, paused: true, pending: 'ask', pauseCards: 1, last: 'failed', quiet: 0, care: ['paused', 'run-failed'],
            nextTick: { started: false, failures: 3, paused: true, cards: 1 } }
        : { failures: 0, paused: false, pending: null, pauseCards: 0, last: 'quiet', quiet: 1, care: [],
            nextTick: { started: true, failures: 1, paused: false, cards: 0 } });
      const recovered = await run(mode, answer, true);
      if (JSON.stringify(control) !== JSON.stringify(recovered)) mismatches++;
    }
  }
  console.log('Restart outcomes differing from controls: ' + mismatches + '/4');
  process.exitCode = mismatches ? 1 : 0;
}
