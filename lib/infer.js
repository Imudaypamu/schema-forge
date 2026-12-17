'use strict';
/**
 * Schema inference: JSON / JSON Lines / CSV samples -> a merged, nullable-aware schema tree.
 * Node shape: { type, nullable, count, nulls, fields?: [{name, node, present}], element?: node, precision?, scale?, examples: [] }
 * Primitive types: string, int, long, double, decimal, boolean, date, timestamp, null
 */

const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;
const TS_RE = /^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(:\d{2}(\.\d{1,9})?)?(Z|[+-]\d{2}:?\d{2})?$/;
const INT_RE = /^-?(0|[1-9]\d*)$/;
const NUM_RE = /^-?(\d+\.\d+|\d+(\.\d+)?[eE][+-]?\d+)$/;
const BOOL_RE = /^(true|false)$/i;
const NULL_STR = new Set(['', 'null', 'NULL', 'None', 'N/A', '\\N']);

function leaf(type, extra) { return Object.assign({ type, nullable: false, count: 0, nulls: 0, examples: [] }, extra || {}); }

function typeOfValue(v, opts) {
  if (v === null || v === undefined) return leaf('null');
  if (Array.isArray(v)) {
    let el = null;
    for (const x of v) el = merge(el, typeOfValue(x, opts));
    return { type: 'array', nullable: false, count: 0, nulls: 0, element: el || leaf('null'), examples: [], maxLen: v.length };
  }
  if (typeof v === 'object') {
    const fields = [];
    for (const [k, x] of Object.entries(v)) fields.push({ name: k, node: typeOfValue(x, opts), present: 1 });
    return { type: 'struct', nullable: false, count: 0, nulls: 0, fields, examples: [], records: 1 };
  }
  if (typeof v === 'boolean') return leaf('boolean');
  if (typeof v === 'number') {
    if (Number.isInteger(v)) return leaf(Math.abs(v) > 2147483647 ? 'long' : 'int');
    return leaf('double');
  }
  const s = String(v);
  if (opts.detectDates !== false) { if (DATE_RE.test(s)) return leaf('date'); if (TS_RE.test(s)) return leaf('timestamp'); }
  if (opts.stringsAsNumbers) {
    if (NULL_STR.has(s.trim())) return leaf('null');
    if (INT_RE.test(s)) return leaf(s.length > 18 ? 'decimal' : Math.abs(+s) > 2147483647 ? 'long' : 'int', s.length > 18 ? { precision: Math.min(38, s.length), scale: 0 } : null);
    if (NUM_RE.test(s)) {
      const dec = s.includes('.') && !/[eE]/.test(s) ? s.split('.')[1].length : 0;
      return opts.decimals && dec > 0 && dec <= 6 ? leaf('decimal', { precision: Math.min(38, s.replace('-', '').replace('.', '').length + 2), scale: dec }) : leaf('double');
    }
    if (BOOL_RE.test(s)) return leaf('boolean');
  }
  return leaf('string');
}

const NUM_RANK = { int: 1, long: 2, decimal: 3, double: 4 };

/** Merge two schema nodes (widening). */
function merge(a, b) {
  if (!a) return b; if (!b) return a;
  if (a.type === 'null' && b.type !== 'null') return { ...b, nullable: true };
  if (b.type === 'null' && a.type !== 'null') return { ...a, nullable: true };
  const nullable = a.nullable || b.nullable;
  if (a.type === b.type) {
    if (a.type === 'struct') {
      const map = new Map(a.fields.map((f) => [f.name, { ...f }]));
      const out = [...a.fields.map((f) => f.name)];
      for (const f of b.fields) {
        if (map.has(f.name)) { const cur = map.get(f.name); map.set(f.name, { name: f.name, node: merge(cur.node, f.node), present: cur.present + f.present }); }
        else { map.set(f.name, { ...f }); out.push(f.name); }
      }
      return { ...a, nullable, fields: out.map((n) => map.get(n)), records: (a.records || 1) + (b.records || 1) };
    }
    if (a.type === 'array') return { ...a, nullable, element: merge(a.element, b.element), maxLen: Math.max(a.maxLen || 0, b.maxLen || 0) };
    if (a.type === 'decimal') return { ...a, nullable, precision: Math.max(a.precision, b.precision), scale: Math.max(a.scale, b.scale) };
    return { ...a, nullable };
  }
  if (NUM_RANK[a.type] && NUM_RANK[b.type]) {
    const hi = NUM_RANK[a.type] > NUM_RANK[b.type] ? a : b;
    if (hi.type === 'decimal' && (a.type === 'double' || b.type === 'double')) return { ...leaf('double'), nullable };
    return { ...hi, nullable };
  }
  if ((a.type === 'date' && b.type === 'timestamp') || (a.type === 'timestamp' && b.type === 'date')) return { ...leaf('timestamp'), nullable };
  return { ...leaf('string'), nullable, conflict: `${a.type} | ${b.type}` };
}

/** Infer from an array of records; computes field presence and nullability. */
function inferRecords(records, opts = {}) {
  let root = null;
  const n = records.length;
  for (const r of records) root = merge(root, typeOfValue(r && typeof r === 'object' && !Array.isArray(r) ? r : { value: r }, opts));
  if (!root) root = { type: 'struct', fields: [], nullable: false, records: 0 };
  // fields not present in every record are nullable
  (function mark(node, total) {
    if (node.type === 'struct') {
      const t = node.records || total;
      node.fields.forEach((f) => { if (f.present < t) f.node.nullable = true; f.presence = t ? f.present / t : 1; mark(f.node, f.present); });
    } else if (node.type === 'array' && node.element) mark(node.element, total);
  })(root, n);
  collectExamples(root, records);
  return root;
}

function collectExamples(root, records) {
  if (root.type !== 'struct') return;
  root.fields.forEach((f) => {
    if (f.node.type === 'struct' || f.node.type === 'array') return;
    const ex = [];
    for (const r of records) { if (r && r[f.name] !== undefined && r[f.name] !== null && ex.length < 3 && !ex.includes(String(r[f.name]))) ex.push(String(r[f.name]).slice(0, 40)); }
    f.node.examples = ex;
  });
}

function splitCsvLine(line, d) {
  const out = []; let cur = ''; let q = false;
  for (let i = 0; i < line.length; i++) {
    const c = line[i];
    if (q) { if (c === '"') { if (line[i + 1] === '"') { cur += '"'; i++; } else q = false; } else cur += c; }
    else if (c === '"') q = true; else if (c === d) { out.push(cur); cur = ''; } else cur += c;
  }
  out.push(cur); return out;
}

/** Parse sample text: auto-detect JSON array/object, JSON Lines or CSV/TSV. */
function parseSample(text, opts = {}) {
  const t = String(text || '').replace(/^﻿/, '').trim();
  if (!t) return { format: 'empty', records: [] };
  const limit = opts.maxRecords || 5000;
  if (t[0] === '[' || (t[0] === '{' && !/\}\s*\r?\n\s*\{/.test(t))) {
    try {
      const v = JSON.parse(t);
      if (Array.isArray(v)) return { format: 'json', records: v.slice(0, limit) };
      // {"data": [...]} style API responses: infer the records inside the wrapper
      const arrKey = Object.keys(v).find((k) => Array.isArray(v[k]) && v[k].length && v[k][0] && typeof v[k][0] === 'object' && Object.keys(v).length <= 3);
      return arrKey ? { format: 'json', records: v[arrKey].slice(0, limit), wrapperKey: arrKey } : { format: 'json', records: [v] };
    } catch (e) { if (t[0] === '[') throw new Error('Invalid JSON: ' + e.message); }
  }
  if (t[0] === '{') {
    const recs = []; let bad = 0;
    for (const line of t.split(/\r?\n/)) { if (!line.trim()) continue; try { recs.push(JSON.parse(line)); } catch (_) { bad++; } if (recs.length >= limit) break; }
    if (recs.length) return { format: 'jsonl', records: recs, badLines: bad };
  }
  const lines = t.split(/\r?\n/).filter((l) => l.trim());
  const delims = [',', '\t', ';', '|'];
  const d = delims.map((x) => [x, splitCsvLine(lines[0], x).length]).sort((a, b) => b[1] - a[1])[0][0];
  const header = splitCsvLine(lines[0], d).map((h, i) => h.trim() || `col_${i + 1}`);
  const records = lines.slice(1, limit + 1).map((l) => { const parts = splitCsvLine(l, d); const o = {}; header.forEach((h, i) => { o[h] = parts[i] === undefined ? null : parts[i]; }); return o; });
  return { format: d === '\t' ? 'tsv' : 'csv', delimiter: d, records, csv: true };
}

function infer(text, opts = {}) {
  const parsed = parseSample(text, opts);
  const root = inferRecords(parsed.records, { ...opts, stringsAsNumbers: parsed.csv || opts.stringsAsNumbers });
  return { ...parsed, root, stats: stats(root), records: undefined, recordCount: parsed.records.length };
}

function stats(root) {
  let fields = 0; let depth = 0; let nullable = 0; let conflicts = 0; let arrays = 0; let structs = 0;
  (function walk(n, d) {
    depth = Math.max(depth, d);
    if (n.type === 'struct') { structs++; n.fields.forEach((f) => { fields++; if (f.node.nullable) nullable++; if (f.node.conflict) conflicts++; walk(f.node, d + 1); }); }
    else if (n.type === 'array') { arrays++; walk(n.element, d); }
  })(root, 0);
  return { fields, depth, nullable, conflicts, arrays, structs: structs - 1 };
}

module.exports = { infer, inferRecords, parseSample, merge, typeOfValue };
