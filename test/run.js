'use strict';
const fs = require('fs');
const path = require('path');
const { test, run, assert } = require('./harness');
const { infer, merge, typeOfValue } = require('../lib/infer');
const { generateAll, GENERATORS, snake } = require('../lib/generators');

const sample = fs.readFileSync(path.join(__dirname, '..', 'samples', 'orders_api_response.json'), 'utf8');
const field = (node, name) => node.fields.find((f) => f.name === name);

test('type widening rules', () => {
  assert.strictEqual(merge(typeOfValue(1, {}), typeOfValue(2.5, {})).type, 'double');
  assert.strictEqual(merge(typeOfValue(1, {}), typeOfValue(5e9, {})).type, 'long');
  assert.strictEqual(merge(typeOfValue('2024-01-01', {}), typeOfValue('2024-01-01T00:00:00Z', {})).type, 'timestamp');
  const m = merge(typeOfValue(1, {}), typeOfValue('x', {}));
  assert.strictEqual(m.type, 'string'); assert.ok(m.conflict);
  assert.ok(merge(typeOfValue(null, {}), typeOfValue(1, {})).nullable);
});

test('unwraps API response and infers nested schema', () => {
  const r = infer(sample);
  assert.strictEqual(r.wrapperKey, 'data');
  assert.strictEqual(r.recordCount, 3);
  const root = r.root;
  assert.strictEqual(field(root, 'orderId').node.type, 'long');
  assert.strictEqual(field(root, 'total').node.type, 'double');
  assert.strictEqual(field(root, 'orderDate').node.type, 'date');
  assert.strictEqual(field(root, 'createdAt').node.type, 'timestamp');
  assert.ok(field(root, 'giftMessage').node.nullable, 'missing field nullable');
  assert.ok(field(root, 'shipping').node.nullable, 'null struct nullable');
  const items = field(root, 'items').node;
  assert.strictEqual(items.type, 'array');
  assert.strictEqual(field(items.element, 'unitPrice').node.type, 'double');
  assert.ok(field(items.element, 'discount').node.nullable);
  assert.strictEqual(field(root, 'tags').node.element.type, 'string');
  assert.ok(field(field(root, 'customer').node, 'email').node.nullable);
});

test('csv inference converts numeric strings', () => {
  const r = infer('id,amount,flag,day\n1,10.5,true,2024-01-01\n2,,false,2024-01-02\n');
  assert.strictEqual(r.format, 'csv');
  assert.strictEqual(field(r.root, 'id').node.type, 'int');
  assert.strictEqual(field(r.root, 'amount').node.type, 'double');
  assert.ok(field(r.root, 'amount').node.nullable);
  assert.strictEqual(field(r.root, 'flag').node.type, 'boolean');
});

test('jsonl inference', () => {
  const r = infer('{"a":1}\n{"a":2,"b":"x"}\n');
  assert.strictEqual(r.format, 'jsonl');
  assert.ok(field(r.root, 'b').node.nullable);
});

test('all generators produce output', () => {
  const r = infer(sample);
  const out = generateAll(r.root, { tableName: 'orders', location: 's3://lake/orders/', format: 'parquet', partitionKeys: ['orderDate'], naming: 'keep' });
  for (const g of GENERATORS) assert.ok(out[g.id] && !out[g.id].includes('generator error'), g.id + ': ' + out[g.id]);
  assert.ok(out.pyspark.includes('StructField("items", ArrayType(StructType(['));
  assert.ok(out.pyspark.includes('LongType()'));
  assert.ok(out.athena.includes('PARTITIONED BY (`orderDate` string)'));
  assert.ok(out.athena.includes('`items` array<struct<sku:string,qty:int,unitPrice:double,discount:double>>'));
  assert.ok(out.redshift.includes('SUPER'));
  JSON.parse(out.jsonschema); JSON.parse(out.avro);
  JSON.parse(out.glue.split('\n').slice(1).join('\n'));
  assert.ok(out.pydantic.includes('class Orders(BaseModel):'));
  assert.ok(out.pydantic.includes('order_id: int = Field(alias="orderId")'));
  assert.ok(out.typescript.includes('export interface Orders'));
  assert.ok(out.scala.includes('case class Orders('));
});

test('snake_case naming option', () => {
  const r = infer(sample);
  const out = generateAll(r.root, { tableName: 'orders', naming: 'snake' });
  assert.ok(out.pyspark.includes('"order_id"'));
  assert.strictEqual(snake('createdAt'), 'created_at');
});

test('drift detection and insights', () => {
  const { diff, insights } = require('../lib/analysis');
  const v2 = fs.readFileSync(path.join(__dirname, '..', 'samples', 'orders_v2.json'), 'utf8');
  const d = diff(infer(sample).root, infer(v2).root);
  const by = (p) => d.changes.find((c) => c.path === p);
  assert.strictEqual(by('channel').kind, 'added');
  assert.strictEqual(by('customer.email').kind, 'removed');
  assert.strictEqual(by('total').kind, 'type');
  assert.strictEqual(by('orderDate').kind, 'widened');
  assert.ok(!d.compatible && d.breaking >= 3);
  const ins = insights(infer(fs.readFileSync(path.join(__dirname, '..', 'samples', 'customers_export.csv'), 'utf8')).root, { recordCount: 6 });
  assert.ok(ins.some((i) => /needs quoting/.test(i.title)), JSON.stringify(ins.map((i) => i.title)));
});

run();
