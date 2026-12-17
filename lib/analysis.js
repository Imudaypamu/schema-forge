'use strict';
/** Schema analysis: flattening, data-lake readiness insights and schema drift (evolution) comparison. */

const RESERVED = new Set(['all', 'alter', 'and', 'array', 'as', 'between', 'by', 'case', 'cast', 'column', 'create', 'cross', 'cube', 'current', 'date', 'delete', 'desc', 'distinct', 'drop', 'else', 'end', 'exists', 'false', 'for', 'from', 'full', 'function', 'group', 'grouping', 'having', 'in', 'inner', 'insert', 'interval', 'into', 'is', 'join', 'left', 'like', 'limit', 'map', 'natural', 'not', 'null', 'of', 'on', 'or', 'order', 'outer', 'partition', 'range', 'right', 'rollup', 'rows', 'select', 'set', 'table', 'then', 'time', 'timestamp', 'to', 'true', 'union', 'update', 'user', 'using', 'values', 'when', 'where', 'window', 'with']);

function typeLabel(n) {
  if (!n) return 'null';
  if (n.type === 'array') return `array<${typeLabel(n.element)}>`;
  if (n.type === 'struct') return `struct<${n.fields.length}>`;
  if (n.type === 'decimal') return `decimal(${n.precision},${n.scale})`;
  return n.type;
}

/** Flatten a schema tree into rows: { path, name, depth, type, label, nullable, presence, examples, conflict, kind } */
function flatten(root) {
  const rows = [];
  (function walk(node, prefix, depth) {
    if (node.type !== 'struct') return;
    for (const f of node.fields) {
      const p = prefix ? `${prefix}.${f.name}` : f.name;
      let leaf = f.node; let arr = 0;
      while (leaf.type === 'array') { leaf = leaf.element; arr++; }
      rows.push({ path: p, name: f.name, depth, type: f.node.type, label: typeLabel(f.node), nullable: !!f.node.nullable, presence: f.presence === undefined ? 1 : f.presence,
        examples: f.node.examples || [], conflict: f.node.conflict || leaf.conflict || null, kind: leaf.type === 'struct' ? 'struct' : arr ? 'array' : 'scalar', allNull: leaf.type === 'null' });
      if (leaf.type === 'struct') walk(leaf, p + (arr ? '[]'.repeat(arr) : ''), depth + 1);
    }
  })(root, '', 0);
  return rows;
}

/** Insights about how well the inferred schema will behave in Spark / Athena / Glue / Redshift. */
function insights(root, meta = {}) {
  const out = [];
  const rows = flatten(root);
  const add = (severity, title, detail, fix, path) => out.push({ severity, title, detail, fix, path });
  rows.filter((r) => r.conflict).forEach((r) => add('serious', `Type conflict in ${r.path}`, `Values mix ${r.conflict}; the column was widened to string.`, 'Cast upstream, or keep it as string and parse with try_cast / from_json in the consumer.', r.path));
  rows.filter((r) => r.allNull).forEach((r) => add('warning', `${r.path} is always null`, 'No non-null value was seen, so the type is unknown and generated as string.', 'Provide a larger sample or declare the type explicitly.', r.path));
  const mixed = rows.filter((r) => /[A-Z]/.test(r.name));
  if (mixed.length) add('warning', `${mixed.length} camelCase / mixed-case column${mixed.length > 1 ? 's' : ''}`, `Athena and the Glue Catalog lowercase column names (e.g. ${mixed.slice(0, 3).map((r) => r.name).join(', ')}), so case-sensitive readers can miss them.`, 'Use the snake_case naming option to generate lake-friendly names.', mixed[0].path);
  const bad = rows.filter((r) => !/^[A-Za-z_][A-Za-z0-9_]*$/.test(r.name));
  bad.forEach((r) => add('serious', `Column ${r.path} needs quoting`, 'It contains spaces, dashes or starts with a digit; Hive/Athena DDL and Parquet writers may reject it.', 'Rename with withColumnRenamed / alias, or use snake_case naming.', r.path));
  const reserved = rows.filter((r) => RESERVED.has(r.name.toLowerCase()));
  reserved.forEach((r) => add('info', `${r.path} is a SQL reserved word`, 'Generators quote it, but every hand-written query will need backticks/quotes too.', 'Consider renaming (e.g. order → order_id, date → event_date).', r.path));
  const deep = rows.filter((r) => r.depth >= 3);
  if (deep.length) add('info', `Nested ${Math.max(...deep.map((r) => r.depth)) + 1} levels deep`, 'Deeply nested structs are hard to query in Athena and Redshift Spectrum.', 'Flatten frequently-queried fields into top-level columns during the ETL.', deep[0].path);
  const sparse = rows.filter((r) => r.presence < 0.5 && r.depth === 0);
  if (sparse.length) add('info', `${sparse.length} sparse column${sparse.length > 1 ? 's' : ''} (present in < 50% of records)`, sparse.slice(0, 5).map((r) => `${r.path} ${Math.round(r.presence * 100)}%`).join(', '), 'Sparse attributes may belong in a separate table or a map<string,string> column.', sparse[0].path);
  const tsStrings = rows.filter((r) => r.type === 'string' && /(_at|_ts|time|date)$/i.test(r.name) && !r.conflict);
  tsStrings.forEach((r) => add('info', `${r.path} looks temporal but is a string`, `Examples: ${r.examples.slice(0, 2).join(', ') || '—'}`, 'Parse with to_timestamp(col, "<pattern>") so partition pruning and date math work.', r.path));
  if (meta.recordCount !== undefined && meta.recordCount < 20) add('info', `Inferred from only ${meta.recordCount} record${meta.recordCount === 1 ? '' : 's'}`, 'Nullability and numeric widening are more reliable with larger samples.', 'Paste more records (up to the schemaForge.maxRecords limit).');
  if (!out.some((i) => i.severity === 'serious' || i.severity === 'warning')) add('good', 'Schema is lake-ready', 'No type conflicts, unsafe names or unknown types were found.', '');
  return out;
}

/** Readiness score 0-100. */
function score(list) {
  const w = { critical: 25, serious: 12, warning: 6, info: 1 };
  return Math.max(0, 100 - list.reduce((s, i) => s + (w[i.severity] || 0), 0));
}

const WIDEN_OK = { int: ['long', 'decimal', 'double'], long: ['decimal', 'double'], decimal: ['double'], date: ['timestamp'] };

/**
 * Compare a baseline schema with a new one (e.g. yesterday's vs today's feed).
 * Change kinds: added, removed, widened, narrowed, type, nullable, required.
 * Breaking: removed, narrowed/type change, became required.
 */
function diff(base, next) {
  const a = new Map(flatten(base).map((r) => [r.path, r]));
  const b = new Map(flatten(next).map((r) => [r.path, r]));
  const changes = [];
  for (const [p, r] of b) {
    if (!a.has(p)) { changes.push({ path: p, kind: 'added', from: null, to: r.label, breaking: false, note: r.nullable ? 'new optional column' : 'new column (always present)' }); continue; }
    const o = a.get(p);
    if (o.label !== r.label && !(o.kind === 'struct' && r.kind === 'struct')) {
      const widened = (WIDEN_OK[o.type] || []).includes(r.type) || o.allNull;
      changes.push({ path: p, kind: widened ? 'widened' : (WIDEN_OK[r.type] || []).includes(o.type) ? 'narrowed' : 'type', from: o.label, to: r.label, breaking: !widened, note: widened ? 'safe type promotion' : 'incompatible type change' });
    }
    if (o.nullable !== r.nullable) changes.push({ path: p, kind: r.nullable ? 'nullable' : 'required', from: o.nullable ? 'nullable' : 'required', to: r.nullable ? 'nullable' : 'required', breaking: false, note: r.nullable ? 'readers must handle nulls' : 'column is now always present' });
  }
  for (const [p, r] of a) if (!b.has(p)) changes.push({ path: p, kind: 'removed', from: r.label, to: null, breaking: true, note: 'consumers selecting this column will fail' });
  const breaking = changes.filter((c) => c.breaking).length;
  return { changes, breaking, compatible: breaking === 0, summary: { added: changes.filter((c) => c.kind === 'added').length, removed: changes.filter((c) => c.kind === 'removed').length, changed: changes.filter((c) => ['widened', 'narrowed', 'type'].includes(c.kind)).length, nullability: changes.filter((c) => c.kind === 'nullable' || c.kind === 'required').length } };
}

module.exports = { flatten, insights, score, diff, typeLabel };
