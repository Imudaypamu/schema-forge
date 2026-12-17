'use strict';
const vscode = require('vscode');
const path = require('path');
const fs = require('fs');
const { infer } = require('./lib/infer');
const { generateAll, GENERATORS } = require('./lib/generators');
const { flatten, insights, score, diff } = require('./lib/analysis');
const { createPanel, openUntitled, readText } = require('./lib/panel');

const VIEW = 'schemaForge.dashboard';
const SAMPLES = [
  { name: 'orders_api_response.json', label: 'Nested API response (JSON)' },
  { name: 'customers_export.csv', label: 'CRM export (CSV)' },
  { name: 'orders_v2.json', label: 'Orders feed v2 (JSON)' }
];
let current = null; // { panel, post, pending }
let lastEditor = null;

function cfg() { return vscode.workspace.getConfiguration('schemaForge'); }

function defaults() {
  const c = cfg();
  return {
    tableName: 'my_table', database: c.get('defaultDatabase', 'analytics'), location: c.get('defaultLocation', 's3://my-data-lake/raw/my_table/'),
    format: c.get('defaultFormat', 'parquet'), naming: c.get('naming', 'keep'), partitionKeys: '', decimals: false, namespace: 'com.example.data'
  };
}

function guessTableName(source) {
  const base = String(source || '').replace(/\(selection\)/, '').replace(/\.[^.]+$/, '').trim();
  const s = base.replace(/[^A-Za-z0-9]+/g, '_').replace(/^_+|_+$/g, '').toLowerCase();
  return s && !/^untitled/.test(s) && !/^sample/.test(s) ? s : 'my_table';
}

/** Run inference + all generators + analysis for one input. */
function compute(text, options, source) {
  const c = cfg();
  const maxBytes = c.get('maxInputMB', 20) * 1024 * 1024;
  if (Buffer.byteLength(text, 'utf8') > maxBytes) throw new Error(`Input is larger than schemaForge.maxInputMB (${c.get('maxInputMB', 20)} MB).`);
  const opts = { ...defaults(), ...(options || {}) };
  const t0 = Date.now();
  const inf = infer(text, { maxRecords: c.get('maxRecords', 5000), detectDates: c.get('detectDates', true), decimals: !!opts.decimals });
  if (!inf.recordCount) throw new Error('No records found. Paste a JSON array/object, JSON Lines or CSV with a header row.');
  const genOpts = { ...opts, partitionKeys: String(opts.partitionKeys || '').split(',').map((s) => s.trim()).filter(Boolean) };
  const outputs = generateAll(inf.root, genOpts);
  const list = insights(inf.root, { recordCount: inf.recordCount });
  return {
    source: source || 'Pasted sample', text, options: opts,
    format: inf.format, recordCount: inf.recordCount, wrapperKey: inf.wrapperKey || null, delimiter: inf.delimiter || null, badLines: inf.badLines || 0,
    stats: inf.stats, root: inf.root, flat: flatten(inf.root), insights: list, score: score(list), outputs,
    generators: GENERATORS.map((g) => ({ id: g.id, label: g.label, language: g.language })), ms: Date.now() - t0
  };
}

function textFromEditor(editor) {
  const ed = editor || vscode.window.activeTextEditor || lastEditor;
  if (!ed) return null;
  const sel = ed.selection;
  const useSel = sel && !sel.isEmpty;
  return { text: useSel ? ed.document.getText(sel) : ed.document.getText(), source: path.basename(ed.document.fileName || 'Untitled') + (useSel ? ' (selection)' : '') };
}

function show(context, input, pendingDiff) {
  let pending = null;
  if (input && input.text && input.text.trim()) {
    try { pending = compute(input.text, { tableName: guessTableName(input.source) }, input.source); }
    catch (e) { vscode.window.showWarningMessage(`Schema Forge: ${e.message}`); }
  }
  const { panel, reused, post } = createPanel(context, {
    viewType: VIEW, title: 'Schema Forge', script: 'app.js', styles: ['app.css'],
    initial: { defaults: defaults(), samples: SAMPLES, defaultTarget: cfg().get('defaultTarget', 'pyspark') },
    onMessage: (msg, _p, postMsg) => onMessage(context, msg, postMsg)
  });
  if (!reused) { current = { panel, post, pending, pendingDiff }; panel.onDidDispose(() => { current = null; }); }
  else { if (pending) post('result', pending); if (pendingDiff) post('diffResult', pendingDiff); }
}

async function onMessage(context, msg, post) {
  const p = msg.payload || {};
  switch (msg.type) {
    case 'ready':
      if (current && current.pending) { post('result', current.pending); current.pending = null; }
      if (current && current.pendingDiff) { post('diffResult', current.pendingDiff); current.pendingDiff = null; }
      break;
    case 'infer':
      try { post('result', compute(p.text || '', p.options, p.source)); }
      catch (e) { post('error', { message: e.message }); }
      break;
    case 'loadEditor': {
      const t = textFromEditor(lastEditor);
      if (!t || !t.text.trim()) { post('error', { message: 'Open a JSON, JSON Lines or CSV file (or select some records) first.' }); return; }
      post('result', compute(t.text, { ...(p.options || {}), tableName: guessTableName(t.source) }, t.source));
      break;
    }
    case 'loadSample': {
      const text = fs.readFileSync(path.join(context.extensionPath, 'samples', p.name), 'utf8');
      if (p.slot) { post('diffInput', { slot: p.slot, text, source: p.name }); return; }
      post('result', compute(text, { ...(p.options || {}), tableName: guessTableName(p.name) }, `Sample: ${p.name}`));
      break;
    }
    case 'pickFile': {
      const files = await vscode.window.showOpenDialog({ canSelectMany: false, filters: { 'Data samples': ['json', 'jsonl', 'ndjson', 'csv', 'tsv', 'txt'] } });
      if (!files || !files.length) return;
      const text = await readText(files[0]);
      if (p.slot) post('diffInput', { slot: p.slot, text, source: path.basename(files[0].fsPath) });
      else post('result', compute(text, { ...(p.options || {}), tableName: guessTableName(path.basename(files[0].fsPath)) }, path.basename(files[0].fsPath)));
      break;
    }
    case 'diff': {
      const r = diffPayload(p);
      if (!r.baseCount || !r.nextCount) { post('error', { message: 'Both baseline and new samples need at least one record.' }); return; }
      post('diffResult', r);
      break;
    }
    case 'insert': {
      const ed = lastEditor && !lastEditor.document.isClosed ? lastEditor : null;
      if (!ed) { await openUntitled(p.content, p.language); return; }
      await vscode.window.showTextDocument(ed.document, ed.viewColumn);
      await ed.edit((b) => ed.selections.forEach((s) => b.replace(s, p.content)));
      vscode.window.setStatusBarMessage('$(check) Schema Forge: inserted at cursor', 2500);
      break;
    }
    case 'saveAs': {
      const folder = vscode.workspace.workspaceFolders && vscode.workspace.workspaceFolders[0];
      const target = await vscode.window.showSaveDialog({ defaultUri: folder ? vscode.Uri.joinPath(folder.uri, p.fileName) : undefined });
      if (!target) return;
      await vscode.workspace.fs.writeFile(target, Buffer.from(p.content, 'utf8'));
      await vscode.window.showTextDocument(target, { preview: false, viewColumn: vscode.ViewColumn.Beside });
      break;
    }
    default: break;
  }
}

/** Quick path: infer from the editor/file and open one generated artifact without the dashboard. */
async function quickGenerate(uri) {
  let t;
  if (uri && uri.fsPath) t = { text: await readText(uri), source: path.basename(uri.fsPath) };
  else t = textFromEditor();
  if (!t || !t.text.trim()) { vscode.window.showWarningMessage('Schema Forge: open or select a JSON / JSON Lines / CSV sample first.'); return; }
  let res;
  try { res = compute(t.text, { tableName: guessTableName(t.source) }, t.source); }
  catch (e) { vscode.window.showErrorMessage(`Schema Forge: ${e.message}`); return; }
  const def = cfg().get('defaultTarget', 'pyspark');
  const items = GENERATORS.map((g) => ({ label: g.label, description: g.id === def ? 'default' : '', detail: res.outputs[g.id].split('\n').find((l) => l.trim() && !/^(#|--|\/\/)/.test(l.trim())) || '', id: g.id, language: g.language }));
  items.sort((a, b) => (b.id === def) - (a.id === def));
  const pick = await vscode.window.showQuickPick(items, { title: `Schema Forge · ${res.flat.length} fields from ${res.recordCount} ${res.format.toUpperCase()} records`, placeHolder: 'Generate…', matchOnDetail: true });
  if (!pick) return;
  await openUntitled(res.outputs[pick.id], pick.language === 'jsonc' ? 'jsonc' : pick.language);
}

async function compareFiles(uri, uris) {
  let files = Array.isArray(uris) && uris.length === 2 ? uris : null;
  if (!files) {
    const picked = await vscode.window.showOpenDialog({ canSelectMany: true, openLabel: 'Compare schemas', title: 'Select the baseline and the new sample (2 files)', filters: { 'Data samples': ['json', 'jsonl', 'ndjson', 'csv', 'tsv'] } });
    if (!picked || picked.length !== 2) { if (picked) vscode.window.showWarningMessage('Schema Forge: select exactly two files.'); return; }
    files = picked;
  }
  const [a, b] = await Promise.all(files.map(readText));
  return { base: a, next: b, baseSource: path.basename(files[0].fsPath), nextSource: path.basename(files[1].fsPath) };
}

function activate(context) {
  lastEditor = vscode.window.activeTextEditor || null;
  context.subscriptions.push(
    vscode.window.onDidChangeActiveTextEditor((e) => { if (e && e.document.uri.scheme !== 'output') lastEditor = e; }),
    vscode.commands.registerCommand('schemaForge.open', () => show(context, null)),
    vscode.commands.registerCommand('schemaForge.fromEditor', () => show(context, textFromEditor())),
    vscode.commands.registerCommand('schemaForge.fromFile', async (uri) => {
      const target = uri || (vscode.window.activeTextEditor && vscode.window.activeTextEditor.document.uri);
      if (!target) return show(context, null);
      show(context, { text: await readText(target), source: path.basename(target.fsPath) });
    }),
    vscode.commands.registerCommand('schemaForge.quickGenerate', quickGenerate),
    vscode.commands.registerCommand('schemaForge.compare', async (uri, uris) => {
      const input = await compareFiles(uri, uris);
      if (!input) return;
      show(context, null, diffPayload(input));
    }),
    vscode.commands.registerCommand('schemaForge.openSample', () => {
      const text = fs.readFileSync(path.join(context.extensionPath, 'samples', SAMPLES[0].name), 'utf8');
      show(context, { text, source: `Sample: ${SAMPLES[0].name}` });
    })
  );
  return { compute, diff: diffPayload };
}

function diffPayload(input) {
  const a = infer(input.base || ''); const b = infer(input.next || '');
  return { ...diff(a.root, b.root), baseSource: input.baseSource, nextSource: input.nextSource, baseCount: a.recordCount, nextCount: b.recordCount, base: input.base, next: input.next };
}

function deactivate() {}
module.exports = { activate, deactivate };
