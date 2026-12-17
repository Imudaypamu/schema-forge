'use strict';
/**
 * Code generators: schema tree -> PySpark, Spark DDL, Athena/Glue, Redshift, Glue Catalog JSON,
 * JSON Schema, Pydantic, dataclasses, TypeScript, Avro, Scala.
 */

function snake(s) { return String(s).replace(/([a-z0-9])([A-Z])/g, '$1_$2').replace(/[^A-Za-z0-9]+/g, '_').replace(/^_+|_+$/g, '').toLowerCase() || 'field'; }
function pascal(s) { return String(s).replace(/(^|[^A-Za-z0-9])([a-z0-9])/gi, (_, __, c) => c.toUpperCase()).replace(/[^A-Za-z0-9]/g, '') || 'Model'; }
function camel(s) { const p = pascal(s); return p[0].toLowerCase() + p.slice(1); }
function colName(name, opts) { return opts.naming === 'snake' ? snake(name) : name; }
function needsQuote(n) { return !/^[A-Za-z_][A-Za-z0-9_]*$/.test(n); }
function bq(n) { return needsQuote(n) ? '`' + n.replace(/`/g, '``') + '`' : n; }
function dq(n) { return needsQuote(n) || /^(user|order|group|table|select|from|where|date|timestamp)$/i.test(n) ? '"' + n.replace(/"/g, '""') + '"' : n; }
function pyIdent(n) { let s = snake(n); if (/^\d/.test(s)) s = 'f_' + s; if (/^(class|def|from|import|global|in|is|lambda|not|or|and|pass|return|try|while|with|yield|None|True|False|type|id)$/.test(s)) s += '_'; return s; }

// ---------------------------------------------------------------- Spark
const SPARK = { string: 'StringType()', int: 'IntegerType()', long: 'LongType()', double: 'DoubleType()', boolean: 'BooleanType()', date: 'DateType()', timestamp: 'TimestampType()', null: 'StringType()' };
function sparkType(n, ind) {
  if (n.type === 'struct') return `StructType([\n${n.fields.map((f) => `${ind}    StructField(${JSON.stringify(f.name)}, ${sparkType(f.node, ind + '    ')}, ${f.node.nullable ? 'True' : 'False'}),`).join('\n')}\n${ind}])`;
  if (n.type === 'array') return `ArrayType(${sparkType(n.element, ind)}, ${n.element.nullable ? 'True' : 'False'})`;
  if (n.type === 'decimal') return `DecimalType(${n.precision || 38}, ${n.scale || 0})`;
  return SPARK[n.type] || 'StringType()';
}
function pyspark(root, opts) {
  const used = new Set(['StructType', 'StructField']);
  (function walk(n) { if (n.type === 'struct') n.fields.forEach((f) => walk(f.node)); else if (n.type === 'array') { used.add('ArrayType'); walk(n.element); } else used.add((n.type === 'decimal' ? 'DecimalType()' : SPARK[n.type] || 'StringType()').replace('()', '')); })(root);
  const r = renamed(root, opts);
  const name = pyIdent(opts.tableName || 'my_table') + '_schema';
  const fmt = opts.format || 'parquet';
  const read = fmt === 'csv' ? `spark.read.schema(${name}).option("header", "true").csv("${opts.location || 's3://bucket/path/'}")` : fmt === 'json' ? `spark.read.schema(${name}).json("${opts.location || 's3://bucket/path/'}")` : `spark.read.schema(${name}).parquet("${opts.location || 's3://bucket/path/'}")`;
  return `from pyspark.sql.types import (\n    ${[...used].sort().join(', ')},\n)\n\n${name} = ${sparkType(r, '')}\n\ndf = ${read}\n`;
}
function sqlType(n, dialect) {
  const T = dialect === 'hive'
    ? { string: 'string', int: 'int', long: 'bigint', double: 'double', boolean: 'boolean', date: 'date', timestamp: 'timestamp', null: 'string' }
    : { string: 'STRING', int: 'INT', long: 'BIGINT', double: 'DOUBLE', boolean: 'BOOLEAN', date: 'DATE', timestamp: 'TIMESTAMP', null: 'STRING' };
  const up = dialect !== 'hive';
  if (n.type === 'struct') return `${up ? 'STRUCT' : 'struct'}<${n.fields.map((f) => `${dialect === 'hive' ? f.name : bq(f.name)}${up ? ': ' : ':'}${sqlType(f.node, dialect)}`).join(up ? ', ' : ',')}>`;
  if (n.type === 'array') return `${up ? 'ARRAY' : 'array'}<${sqlType(n.element, dialect)}>`;
  if (n.type === 'decimal') return `${up ? 'DECIMAL' : 'decimal'}(${n.precision || 38},${n.scale || 0})`;
  return T[n.type] || T.string;
}
function sparkDdl(root, opts) {
  const r = renamed(root, opts);
  const cols = r.fields.map((f) => `${bq(f.name)} ${sqlType(f.node)}${f.node.nullable ? '' : ' NOT NULL'}`);
  const tbl = opts.tableName || 'my_table';
  return `-- Spark SQL schema string (use with spark.read.schema(...) or from_json)\n${cols.join(', ')}\n\n-- Spark SQL / Delta table\nCREATE TABLE IF NOT EXISTS ${bq(tbl)} (\n  ${cols.join(',\n  ')}\n)\nUSING ${opts.format === 'csv' || opts.format === 'json' ? opts.format.toUpperCase() : 'PARQUET'}${partitionClause(opts, 'spark')}\nLOCATION '${opts.location || 's3://bucket/path/'}';\n`;
}
function partitionClause(opts, kind) {
  const p = (opts.partitionKeys || []).filter(Boolean);
  if (!p.length) return '';
  return kind === 'spark' ? `\nPARTITIONED BY (${p.map(bq).join(', ')})` : '';
}

// ---------------------------------------------------------------- Athena / Glue
function athena(root, opts) {
  const r = renamed(root, opts);
  const parts = (opts.partitionKeys || []).filter(Boolean);
  const cols = r.fields.filter((f) => !parts.includes(f.name)).map((f) => `  \`${f.name}\` ${sqlType(f.node, 'hive')}`);
  const pcols = parts.map((p) => `\`${p}\` string`);
  const tbl = opts.tableName || 'my_table';
  const db = opts.database || 'default';
  const loc = opts.location || 's3://bucket/path/';
  if (opts.format === 'iceberg') {
    return `-- Amazon Athena (Iceberg)\nCREATE TABLE ${db}.${tbl} (\n${r.fields.map((f) => `  \`${f.name}\` ${sqlType(f.node, 'hive')}`).join(',\n')}\n)${parts.length ? `\nPARTITIONED BY (${parts.map((p) => '`' + p + '`').join(', ')})` : ''}\nLOCATION '${loc}'\nTBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'parquet', 'write_compression' = 'snappy');\n`;
  }
  let storage;
  if (opts.format === 'json') storage = "ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'\nWITH SERDEPROPERTIES ('ignore.malformed.json' = 'true')\nSTORED AS INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat'\nOUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'";
  else if (opts.format === 'csv') storage = "ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'\nWITH SERDEPROPERTIES ('separatorChar' = ',', 'quoteChar' = '\"', 'escapeChar' = '\\\\')\nSTORED AS TEXTFILE";
  else storage = 'STORED AS PARQUET';
  const props = opts.format === 'csv' ? "TBLPROPERTIES ('skip.header.line.count' = '1')" : opts.format === 'json' ? '' : "TBLPROPERTIES ('parquet.compression' = 'SNAPPY')";
  const projection = parts.length ? `\n-- Tip: enable partition projection instead of MSCK REPAIR TABLE:\n-- ALTER TABLE ${db}.${tbl} SET TBLPROPERTIES ('projection.enabled'='true', ${parts.map((p) => `'projection.${p}.type'='injected'`).join(', ')});\n` : '';
  return `-- Amazon Athena / AWS Glue Data Catalog\nCREATE EXTERNAL TABLE IF NOT EXISTS ${db}.${tbl} (\n${cols.join(',\n')}\n)${pcols.length ? `\nPARTITIONED BY (${pcols.join(', ')})` : ''}\n${storage}\nLOCATION '${loc}'${props ? '\n' + props : ''};\n${projection}`;
}
function glueTableInput(root, opts) {
  const r = renamed(root, opts);
  const parts = (opts.partitionKeys || []).filter(Boolean);
  const fmt = opts.format || 'parquet';
  const sd = {
    parquet: { InputFormat: 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat', OutputFormat: 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat', SerdeInfo: { SerializationLibrary: 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe', Parameters: { 'serialization.format': '1' } } },
    json: { InputFormat: 'org.apache.hadoop.mapred.TextInputFormat', OutputFormat: 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat', SerdeInfo: { SerializationLibrary: 'org.openx.data.jsonserde.JsonSerDe', Parameters: {} } },
    csv: { InputFormat: 'org.apache.hadoop.mapred.TextInputFormat', OutputFormat: 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat', SerdeInfo: { SerializationLibrary: 'org.apache.hadoop.hive.serde2.OpenCSVSerde', Parameters: { separatorChar: ',' } } }
  }[fmt === 'iceberg' ? 'parquet' : fmt];
  const input = {
    Name: opts.tableName || 'my_table', TableType: 'EXTERNAL_TABLE',
    Parameters: { classification: fmt === 'iceberg' ? 'parquet' : fmt, EXTERNAL: 'TRUE', ...(fmt === 'csv' ? { 'skip.header.line.count': '1' } : {}) },
    StorageDescriptor: { Columns: r.fields.filter((f) => !parts.includes(f.name)).map((f) => ({ Name: f.name, Type: sqlType(f.node, 'hive') })), Location: opts.location || 's3://bucket/path/', ...sd },
    PartitionKeys: parts.map((p) => ({ Name: p, Type: 'string' }))
  };
  return `// aws glue create-table --database-name ${opts.database || 'default'} --table-input file://table.json\n${JSON.stringify(input, null, 2)}\n`;
}

// ---------------------------------------------------------------- Redshift
function redshift(root, opts) {
  const r = renamed(root, opts);
  const T = { string: 'VARCHAR(256)', int: 'INTEGER', long: 'BIGINT', double: 'DOUBLE PRECISION', boolean: 'BOOLEAN', date: 'DATE', timestamp: 'TIMESTAMP', null: 'VARCHAR(256)' };
  const cols = r.fields.map((f) => {
    const n = f.node;
    const t = n.type === 'struct' || n.type === 'array' ? 'SUPER' : n.type === 'decimal' ? `DECIMAL(${n.precision || 38},${n.scale || 0})` : T[n.type] || 'VARCHAR(256)';
    return `  ${dq(f.name)} ${t}${n.nullable ? '' : ' NOT NULL'}`;
  });
  const key = r.fields.find((f) => /(^id$|_id$)/i.test(f.name) && !f.node.nullable);
  const sortKey = r.fields.find((f) => f.node.type === 'timestamp' || f.node.type === 'date');
  const tbl = `${opts.database || 'public'}.${opts.tableName || 'my_table'}`;
  const copyFmt = opts.format === 'csv' ? "FORMAT AS CSV IGNOREHEADER 1" : opts.format === 'json' ? "FORMAT AS JSON 'auto'" : 'FORMAT AS PARQUET';
  return `-- Amazon Redshift\nCREATE TABLE IF NOT EXISTS ${tbl} (\n${cols.join(',\n')}\n)\nDISTSTYLE ${key ? `KEY\nDISTKEY (${dq(key.name)})` : 'AUTO'}${sortKey ? `\nSORTKEY (${dq(sortKey.name)})` : ''};\n\n-- Load from S3\nCOPY ${tbl}\nFROM '${opts.location || 's3://bucket/path/'}'\nIAM_ROLE 'arn:aws:iam::<account-id>:role/<redshift-role>'\n${copyFmt};\n`;
}

// ---------------------------------------------------------------- JSON Schema / Avro
function jsonSchemaNode(n) {
  const base = n.type === 'struct' ? { type: 'object', properties: Object.fromEntries(n.fields.map((f) => [f.name, jsonSchemaNode(f.node)])), required: n.fields.filter((f) => !f.node.nullable).map((f) => f.name), additionalProperties: true }
    : n.type === 'array' ? { type: 'array', items: jsonSchemaNode(n.element) }
    : n.type === 'int' || n.type === 'long' ? { type: 'integer' } : n.type === 'double' || n.type === 'decimal' ? { type: 'number' }
    : n.type === 'boolean' ? { type: 'boolean' } : n.type === 'date' ? { type: 'string', format: 'date' } : n.type === 'timestamp' ? { type: 'string', format: 'date-time' } : { type: 'string' };
  if (base.required && !base.required.length) delete base.required;
  if (n.nullable && n.type !== 'struct') base.type = [base.type, 'null'];
  if (n.examples && n.examples.length) base.examples = n.examples.slice(0, 2);
  return base;
}
function jsonSchema(root, opts) {
  const s = { $schema: 'https://json-schema.org/draft/2020-12/schema', $id: `https://example.com/schemas/${opts.tableName || 'record'}.json`, title: pascal(opts.tableName || 'Record'), ...jsonSchemaNode(renamed(root, opts)) };
  return JSON.stringify(s, null, 2) + '\n';
}
function avro(root, opts) {
  const ns = opts.namespace || 'com.example.data';
  const seen = new Set();
  function rec(n, name) {
    let nm = pascal(name); while (seen.has(nm)) nm += '_'; seen.add(nm);
    return { type: 'record', name: nm, namespace: ns, fields: n.fields.map((f) => ({ name: f.name.replace(/[^A-Za-z0-9_]/g, '_'), type: f.node.nullable ? ['null', t(f.node, f.name)] : t(f.node, f.name), ...(f.node.nullable ? { default: null } : {}) })) };
  }
  function t(n, name) {
    if (n.type === 'struct') return rec(n, name);
    if (n.type === 'array') return { type: 'array', items: t(n.element, name + 'Item') };
    if (n.type === 'decimal') return { type: 'bytes', logicalType: 'decimal', precision: n.precision || 38, scale: n.scale || 0 };
    if (n.type === 'date') return { type: 'int', logicalType: 'date' };
    if (n.type === 'timestamp') return { type: 'long', logicalType: 'timestamp-millis' };
    return { string: 'string', int: 'int', long: 'long', double: 'double', boolean: 'boolean', null: 'string' }[n.type] || 'string';
  }
  return JSON.stringify(rec(renamed(root, opts), opts.tableName || 'Record'), null, 2) + '\n';
}

// ---------------------------------------------------------------- Python / TS / Scala
function collectStructs(root, rootName) {
  const out = []; const names = new Set();
  function visit(n, name) {
    if (n.type === 'array') return visit(n.element, name.replace(/s$/, '') + 'Item');
    if (n.type !== 'struct') return null;
    let cls = pascal(name); while (names.has(cls)) cls += '2'; names.add(cls);
    const entry = { cls, fields: [] };
    n.fields.forEach((f) => entry.fields.push({ f, child: visit(f.node, f.name) }));
    out.push(entry); return cls;
  }
  visit(root, rootName);
  return out;
}
function pyType(n, clsOf) {
  if (n.type === 'struct') return clsOf(n);
  if (n.type === 'array') return `list[${pyType(n.element, clsOf)}]`;
  return { string: 'str', int: 'int', long: 'int', double: 'float', decimal: 'Decimal', boolean: 'bool', date: 'date', timestamp: 'datetime', null: 'Any' }[n.type] || 'Any';
}
function pythonModels(root, opts, kind) {
  const r = renamed(root, opts);
  const structs = collectStructs(r, opts.tableName || 'Record');
  const byNode = new Map(); structs.forEach((s) => s.fields.forEach(({ f, child }) => { if (child) byNode.set(arrayLeaf(f.node), child); }));
  byNode.set(r, structs[structs.length - 1].cls);
  const clsOf = (n) => byNode.get(n) || 'dict';
  const lines = [];
  const imports = new Set(['from __future__ import annotations']);
  const body = structs.map((s) => {
    const out = [kind === 'pydantic' ? `class ${s.cls}(BaseModel):` : '@dataclass', ...(kind === 'pydantic' ? [] : [`class ${s.cls}:`])];
    if (kind === 'pydantic') out.push('    model_config = ConfigDict(populate_by_name=True)', '');
    const ordered = kind === 'dataclass' ? [...s.fields].sort((a, b) => (a.f.node.nullable ? 1 : 0) - (b.f.node.nullable ? 1 : 0)) : s.fields;
    ordered.forEach(({ f }) => {
      let t = pyType(f.node, clsOf);
      if (/\bdatetime\b/.test(t)) imports.add('from datetime import date, datetime');
      if (/\bdate\b/.test(t)) imports.add('from datetime import date, datetime');
      if (/Decimal/.test(t)) imports.add('from decimal import Decimal');
      if (/Any/.test(t)) imports.add('from typing import Any');
      const id = pyIdent(f.name);
      const alias = id !== f.name ? (kind === 'pydantic' ? `Field(alias=${JSON.stringify(f.name)}${f.node.nullable ? ', default=None' : ''})` : null) : null;
      if (f.node.nullable) t = `${t} | None`;
      const dflt = alias ? ` = ${alias}` : f.node.nullable ? ' = None' : '';
      out.push(`    ${id}: ${t}${dflt}`);
    });
    if (!s.fields.length) out.push('    pass');
    return out.join('\n');
  });
  if (kind === 'pydantic') imports.add('from pydantic import BaseModel, ConfigDict, Field'); else imports.add('from dataclasses import dataclass');
  lines.push(...[...imports].sort((a, b) => (a.startsWith('from __future__') ? -1 : b.startsWith('from __future__') ? 1 : a.localeCompare(b))), '', '', body.join('\n\n\n'), '');
  return lines.join('\n');
}
function arrayLeaf(n) { while (n.type === 'array') n = n.element; return n; }
function typescript(root, opts) {
  const r = renamed(root, opts);
  const structs = collectStructs(r, opts.tableName || 'Record');
  const byNode = new Map(); structs.forEach((s) => s.fields.forEach(({ f, child }) => { if (child) byNode.set(arrayLeaf(f.node), child); }));
  const t = (n) => n.type === 'struct' ? byNode.get(n) || 'Record<string, unknown>' : n.type === 'array' ? `${t(n.element)}[]` : ({ string: 'string', int: 'number', long: 'number', double: 'number', decimal: 'string', boolean: 'boolean', date: 'string', timestamp: 'string', null: 'unknown' }[n.type] || 'unknown');
  return structs.map((s) => `export interface ${s.cls} {\n${s.fields.map(({ f }) => `  ${needsQuote(f.name) ? JSON.stringify(f.name) : f.name}${f.node.nullable ? '?' : ''}: ${t(f.node)}${f.node.nullable ? ' | null' : ''};${f.node.type === 'timestamp' ? ' // ISO-8601' : f.node.type === 'date' ? ' // YYYY-MM-DD' : ''}`).join('\n')}\n}`).join('\n\n') + '\n';
}
function scala(root, opts) {
  const r = renamed(root, opts);
  const structs = collectStructs(r, opts.tableName || 'Record');
  const byNode = new Map(); structs.forEach((s) => s.fields.forEach(({ f, child }) => { if (child) byNode.set(arrayLeaf(f.node), child); }));
  const t = (n) => n.type === 'struct' ? byNode.get(n) : n.type === 'array' ? `Seq[${t(n.element)}]` : ({ string: 'String', int: 'Int', long: 'Long', double: 'Double', decimal: 'BigDecimal', boolean: 'Boolean', date: 'java.sql.Date', timestamp: 'java.sql.Timestamp', null: 'String' }[n.type] || 'String');
  return structs.map((s) => `case class ${s.cls}(\n${s.fields.map(({ f }) => `  ${needsQuote(f.name) ? '`' + f.name + '`' : camelIfSnake(f.name)}: ${f.node.nullable ? `Option[${t(f.node)}]` : t(f.node)}`).join(',\n')}\n)`).join('\n\n') + '\n';
}
function camelIfSnake(n) { return n; }

/** Apply naming convention to all field names (returns a cloned tree). */
function renamed(root, opts) {
  if (opts.naming !== 'snake') return root;
  const clone = (n) => n.type === 'struct' ? { ...n, fields: n.fields.map((f) => ({ ...f, name: snake(f.name), node: clone(f.node) })) } : n.type === 'array' ? { ...n, element: clone(n.element) } : n;
  return clone(root);
}

const GENERATORS = [
  { id: 'pyspark', label: 'PySpark StructType', language: 'python', fn: pyspark },
  { id: 'sparkddl', label: 'Spark SQL DDL', language: 'sql', fn: sparkDdl },
  { id: 'athena', label: 'Athena / Glue DDL', language: 'sql', fn: athena },
  { id: 'glue', label: 'Glue table-input JSON', language: 'jsonc', fn: glueTableInput },
  { id: 'redshift', label: 'Redshift', language: 'sql', fn: redshift },
  { id: 'jsonschema', label: 'JSON Schema', language: 'json', fn: jsonSchema },
  { id: 'pydantic', label: 'Pydantic v2', language: 'python', fn: (r, o) => pythonModels(r, o, 'pydantic') },
  { id: 'dataclass', label: 'Python dataclasses', language: 'python', fn: (r, o) => pythonModels(r, o, 'dataclass') },
  { id: 'typescript', label: 'TypeScript', language: 'typescript', fn: typescript },
  { id: 'avro', label: 'Avro schema', language: 'json', fn: avro },
  { id: 'scala', label: 'Scala case classes', language: 'scala', fn: scala }
];

function generateAll(root, opts) {
  const out = {};
  for (const g of GENERATORS) { try { out[g.id] = g.fn(root, opts); } catch (e) { out[g.id] = `// generator error: ${e.message}`; } }
  return out;
}

module.exports = { GENERATORS, generateAll, snake, pascal, sparkType };
