/* Schema Forge dashboard */
(function () {
  const { h, clear, fmt, post, on, badge, hero, btn, kpis, card, empty, table, segmented } = UI;
  const app = document.getElementById('app');
  const INIT = window.__INITIAL__ || {};
  const TYPE_GROUPS = {
    string: { label: 'String', color: 'var(--s1)' }, int: { label: 'Integer', color: 'var(--s2)' }, long: { label: 'Integer', color: 'var(--s2)' },
    double: { label: 'Decimal / double', color: 'var(--s3)' }, decimal: { label: 'Decimal / double', color: 'var(--s3)' }, boolean: { label: 'Boolean', color: 'var(--s4)' },
    date: { label: 'Date / time', color: 'var(--s5)' }, timestamp: { label: 'Date / time', color: 'var(--s5)' }, array: { label: 'Array', color: 'var(--s6)' },
    struct: { label: 'Struct', color: 'var(--s7)' }, null: { label: 'Unknown (all null)', color: 'var(--ink-3)' }
  };
  const CHANGE = {
    removed: { status: 'critical', label: 'Removed' }, type: { status: 'critical', label: 'Type change' }, narrowed: { status: 'serious', label: 'Narrowed' },
    added: { status: 'good', label: 'Added' }, widened: { status: 'info', label: 'Widened' }, nullable: { status: 'warning', label: 'Now nullable' }, required: { status: 'info', label: 'Now required' }
  };
  const EXT = { pyspark: 'schema.py', sparkddl: 'table.sql', athena: 'athena_table.sql', glue: 'table_input.json', redshift: 'redshift_table.sql', jsonschema: 'schema.json', pydantic: 'models.py', dataclass: 'models.py', typescript: 'models.ts', avro: 'schema.avsc', scala: 'Models.scala' };

  let result = null;
  let options = Object.assign({}, INIT.defaults || {});
  let gen = UI.getState('gen', INIT.defaultTarget || 'pyspark');
  let driftRes = null;
  const drift = { base: { text: '', source: '' }, next: { text: '', source: '' } };
  let tabsApi = null; let pendingText = '';

  on('result', (r) => { result = r; options = Object.assign({}, options, r.options); if (!drift.next.text) drift.next = { text: r.text, source: r.source }; render(); });
  on('diffResult', (d) => {
    driftRes = d;
    if (d.base !== undefined) { drift.base = { text: d.base, source: d.baseSource }; drift.next = { text: d.next, source: d.nextSource }; }
    if (result && tabsApi) { tabsApi.select('drift'); } else render();
  });
  on('diffInput', (d) => { drift[d.slot] = { text: d.text, source: d.source }; if (result && tabsApi) tabsApi.select('drift'); else render(); });
  on('error', (e) => UI.toast(e.message));

  const typeColor = (t) => (TYPE_GROUPS[t] || TYPE_GROUPS.null).color;
  function typeStr(n) {
    if (!n) return 'null';
    if (n.type === 'array') return `array<${typeStr(n.element)}>`;
    if (n.type === 'struct') return 'struct';
    if (n.type === 'decimal') return `decimal(${n.precision},${n.scale})`;
    return n.type;
  }
  function leafType(n) { while (n && n.type === 'array') n = n.element; return n ? n.type : 'null'; }
  function tpill(text, type) { return h('span', { class: 'tpill', style: { '--tc': typeColor(type) } }, text); }

  // ------------------------------------------------------------------ render
  function render() {
    clear(app);
    if (!result && !driftRes) return renderInput();
    if (!result) { app.appendChild(heroEl()); const body = h('div'); app.appendChild(body); renderDrift(body); return; }
    app.appendChild(heroEl());
    const st = result.stats;
    const serious = result.insights.filter((i) => i.severity === 'serious' || i.severity === 'critical').length;
    const warnings = result.insights.filter((i) => i.severity === 'warning').length;
    app.appendChild(kpis([
      { label: 'Lake readiness', value: result.score + '/100', status: result.score >= 90 ? 'good' : result.score >= 70 ? 'warning' : result.score >= 50 ? 'serious' : 'critical', foot: `${serious} serious · ${warnings} warnings` },
      { label: 'Records sampled', value: fmt.num(result.recordCount), foot: `${result.format.toUpperCase()}${result.wrapperKey ? ' · from "' + result.wrapperKey + '"' : ''}${result.badLines ? ' · ' + result.badLines + ' bad lines' : ''}` },
      { label: 'Columns', value: fmt.num(result.root.fields.length), foot: `${fmt.num(st.fields)} fields incl. nested` },
      { label: 'Nesting', value: String(st.depth), foot: `${st.structs} structs · ${st.arrays} arrays` },
      { label: 'Nullable', value: fmt.num(st.nullable), foot: st.fields ? fmt.pct(st.nullable / st.fields, 0) + ' of fields' : '—' },
      { label: 'Type conflicts', value: fmt.num(st.conflicts), status: st.conflicts ? 'serious' : 'good', foot: st.conflicts ? 'widened to string' : 'consistent types' }
    ]));
    const host = h('div'); app.appendChild(host);
    tabsApi = UI.tabs(host, [
      { id: 'forge', label: 'Schema & code', render: renderForge },
      { id: 'fields', label: 'Fields', count: result.flat.length, render: renderFields },
      { id: 'insights', label: 'Insights', count: result.insights.filter((i) => i.severity !== 'good').length, render: renderInsights },
      { id: 'drift', label: 'Schema drift', render: renderDrift }
    ], { key: 'main' });
  }

  function heroEl() {
    return hero({
      icon: '⚒', title: 'Schema Forge',
      subtitle: result ? `${result.source} · inferred in ${fmt.ms(result.ms)}` : 'Infer schemas from JSON, JSON Lines and CSV samples and generate data-lake code',
      meta: result ? [result.format.toUpperCase(), `${result.recordCount} records`, `${result.flat.length} fields`] : [],
      actions: [
        btn('✎ New sample', () => { result = null; driftRes = null; render(); }),
        btn('⇪ From active editor', () => post('loadEditor', { options })),
        btn('📂 Open file…', () => post('pickFile', { options }), { kind: result ? '' : 'primary' })
      ]
    });
  }

  function renderInput() {
    app.appendChild(heroEl());
    const ta = h('textarea', { class: 'input', rows: 18, placeholder: '[\n  { "order_id": 1, "customer": { "id": "C-1" }, "items": [ { "sku": "A", "qty": 2 } ] }\n]\n\n…or JSON Lines, or CSV with a header row' });
    if (pendingText) ta.value = pendingText;
    ta.addEventListener('input', () => { pendingText = ta.value; });
    const grid = h('div', { class: 'grid' });
    grid.appendChild(card('Paste a data sample', [ta, h('div', { class: 'row wrap mt-12' },
      btn('⚒ Infer schema', () => { if (ta.value.trim()) post('infer', { text: ta.value, options, source: 'Pasted sample' }); else UI.toast('Paste a sample first'); }, { kind: 'primary' }),
      btn('Use active editor', () => post('loadEditor', { options })),
      btn('Open file…', () => post('pickFile', { options })),
      h('span', { class: 'spacer' }),
      btn('⇄ Compare two samples', () => { driftRes = driftRes || { changes: [], empty: true }; render(); }))], { span: 8 }));
    const samples = h('div', { class: 'stack' }, (INIT.samples || []).map((s) => h('div', { class: 'row' }, h('div', { style: { flex: 1 } }, h('div', { style: { fontWeight: 600 } }, s.label), h('div', { class: 'subtle mono' }, s.name)), btn('Load', () => post('loadSample', { name: s.name, options }), { sm: true }))));
    grid.appendChild(card('Try a sample', samples, { span: 4 }));
    grid.appendChild(card('What you get', h('div', { class: 'stack' },
      h('div', { class: 'muted' }, 'Schema Forge merges every record into one schema: numeric widening (int → long → double), date vs timestamp detection, nullability from missing keys and nulls, nested structs and arrays.'),
      h('div', { class: 'row wrap' }, ['PySpark StructType', 'Spark SQL', 'Athena / Glue DDL', 'Glue table-input', 'Redshift', 'JSON Schema', 'Pydantic', 'dataclasses', 'TypeScript', 'Avro', 'Scala'].map((x) => h('span', { class: 'pill' }, x))),
      h('div', { class: 'muted' }, 'Also: data-lake readiness insights and schema drift checks between two samples.')), { span: 12 }));
    app.appendChild(grid);
  }

  // ------------------------------------------------------------------ tab: schema & code
  let debounce = null;
  function reinfer() {
    clearTimeout(debounce);
    debounce = setTimeout(() => post('infer', { text: result.text, options, source: result.source }), 250);
  }

  function renderForge(body) {
    const grid = h('div', { class: 'grid' }); body.appendChild(grid);
    grid.appendChild(card('Target table', optionsForm(), { span: 12 }));

    const tree = h('div', { class: 'tree' });
    buildTree(tree, result.root, 0, '');
    grid.appendChild(card('Inferred schema', tree, { span: 5, hint: '? = nullable', tools: [
      btn('Expand', () => tree.querySelectorAll('.tree-children').forEach((c) => { c.classList.remove('collapsed'); }), { sm: true, kind: 'ghost' }),
      btn('Collapse', () => tree.querySelectorAll('.tree-children').forEach((c) => { c.classList.add('collapsed'); }), { sm: true, kind: 'ghost' })] }));

    const gens = result.generators;
    if (!gens.find((g) => g.id === gen)) gen = gens[0].id;
    const code = h('pre', { class: 'code gen' });
    const chips = h('div', { class: 'gen-chips', role: 'tablist' });
    const setGen = (id) => {
      gen = id; UI.setState('gen', id);
      [...chips.children].forEach((c) => c.classList.toggle('active', c.dataset.id === id));
      code.innerHTML = highlight(result.outputs[id] || '', (gens.find((g) => g.id === id) || {}).language);
    };
    gens.forEach((g) => chips.appendChild(h('button', { class: 'gen-chip', role: 'tab', dataset: { id: g.id }, onclick: () => setGen(g.id) }, g.label)));
    setGen(gen);
    const cur = () => gens.find((g) => g.id === gen);
    grid.appendChild(card('Generated code', [chips, code], { span: 7, tools: [
      btn('Copy', () => UI.copy(result.outputs[gen]), { sm: true }),
      btn('Insert at cursor', () => post('insert', { content: result.outputs[gen], language: cur().language }), { sm: true, title: 'Insert into the last active editor' }),
      btn('Open in editor', () => post('openText', { content: result.outputs[gen], language: cur().language }), { sm: true }),
      btn('Save as…', () => post('saveAs', { content: result.outputs[gen], fileName: (gen === 'pyspark' || gen === 'sparkddl' || gen === 'athena' || gen === 'redshift' ? (options.tableName || 'table') + '_' : '') + EXT[gen] }), { sm: true })] }));

    // charts row
    const groups = {};
    result.flat.forEach((r) => { const t = r.kind === 'scalar' ? r.type : r.type === 'array' ? 'array' : 'struct'; const g = (TYPE_GROUPS[t] || TYPE_GROUPS.null); groups[g.label] = groups[g.label] || { label: g.label, value: 0, color: g.color }; groups[g.label].value++; });
    grid.appendChild(card('Type mix', Charts.donut(Object.values(groups), { valueLabel: 'Fields', fmt: fmt.num, centerLabel: 'fields', ariaLabel: 'Field types' }), { span: 4 }));
    const pres = result.flat.filter((r) => r.depth === 0).map((r) => ({ label: r.name, value: Math.round(r.presence * 100), color: r.presence < 1 ? 'var(--s2)' : 'var(--s1)', title: `${r.path}: present in ${fmt.pct(r.presence, 0)} of records` }))
      .sort((a, b) => a.value - b.value).slice(0, 10);
    grid.appendChild(card('Column coverage', Charts.hbars(pres, { max: 100, fmt: (v) => v + '%', valueLabel: 'Present in' }), { span: 4, hint: 'least-present first' }));
    const top = result.insights.filter((i) => i.severity !== 'good').slice(0, 4);
    grid.appendChild(card('Top insights', top.length ? UI.findingsList(top, { onClick: () => tabsApi.select('insights') }) : UI.findingsList(result.insights), { span: 4, tools: [btn('All →', () => tabsApi.select('insights'), { sm: true, kind: 'ghost' })] }));
  }

  function optionsForm() {
    const field = (label, el, cls) => h('label', { class: 'field' + (cls ? ' ' + cls : '') }, label, el);
    const input = (key, ph) => h('input', { class: 'input', value: options[key] || '', placeholder: ph, oninput: (e) => { options[key] = e.target.value.trim(); reinfer(); } });
    const fmtSel = h('select', { class: 'input', onchange: (e) => { options.format = e.target.value; reinfer(); } },
      [['parquet', 'Parquet'], ['iceberg', 'Iceberg (Athena)'], ['json', 'JSON'], ['csv', 'CSV']].map(([v, l]) => h('option', { value: v, selected: options.format === v }, l)));
    const cols = result.root.fields.filter((f) => f.node.type !== 'struct' && f.node.type !== 'array').map((f) => f.name);
    const dl = h('datalist', { id: 'cols' }, cols.map((c) => h('option', { value: c })));
    const parts = h('input', { class: 'input', list: 'cols', value: options.partitionKeys || '', placeholder: 'e.g. order_date, region', oninput: (e) => { options.partitionKeys = e.target.value; reinfer(); } });
    const dec = h('input', { type: 'checkbox', checked: !!options.decimals, onchange: (e) => { options.decimals = e.target.checked; reinfer(); } });
    return h('div', { class: 'opts' },
      field('Table name', input('tableName', 'my_table')),
      field('Database / schema', input('database', 'analytics')),
      field('S3 location', input('location', 's3://bucket/path/'), 'wide'),
      field('Storage format', fmtSel),
      field('Column naming', segmented([{ label: 'Keep', value: 'keep' }, { label: 'snake_case', value: 'snake' }], options.naming || 'keep', (v) => { options.naming = v; reinfer(); })),
      field('Partition keys', h('div', null, parts, dl)),
      h('label', { class: 'check' }, dec, 'CSV decimals as DECIMAL(p,s)'));
  }

  function buildTree(host, node, depth, prefix) {
    if (!node || node.type !== 'struct') return;
    node.fields.forEach((f) => {
      const lt = leafType(f.node);
      const inner = (function () { let n = f.node; while (n && n.type === 'array') n = n.element; return n; })();
      const hasKids = inner && inner.type === 'struct' && inner.fields.length;
      const pathStr = prefix ? prefix + '.' + f.name : f.name;
      const kids = hasKids ? h('div', { class: 'tree-children' + (depth >= 2 ? ' collapsed' : '') }) : null;
      const caret = h('span', { class: 'caret', 'aria-hidden': 'true' }, hasKids ? (depth >= 2 ? '▶' : '▼') : '');
      const presence = f.presence === undefined ? 1 : f.presence;
      const ex = f.node.examples && f.node.examples.length ? 'Examples: ' + f.node.examples.join(' · ') : '';
      const row = h('div', { class: 'tree-row', style: { paddingLeft: (6 + depth * 18) + 'px' }, title: [pathStr, typeStr(f.node), f.node.conflict ? 'conflict: ' + f.node.conflict : '', ex].filter(Boolean).join('\n'),
        onclick: () => { if (!kids) return; kids.classList.toggle('collapsed'); caret.textContent = kids.classList.contains('collapsed') ? '▶' : '▼'; } },
        caret, h('span', { class: 'name' }, f.name), f.node.nullable ? h('span', { class: 'opt', title: 'nullable' }, '?') : null,
        tpill(f.node.type === 'struct' ? `struct · ${f.node.fields.length}` : typeStr(f.node).replace('array<struct>', `array<struct · ${hasKids ? inner.fields.length : 0}>`), f.node.type === 'array' ? 'array' : f.node.type === 'struct' ? 'struct' : lt),
        f.node.conflict ? badge('serious', 'conflict') : null,
        h('span', { class: 'pres', title: `present in ${fmt.pct(presence, 0)} of parent records` }, presence < 1 ? fmt.pct(presence, 0) : '', h('span', { class: 'track' }, h('i', { style: { width: (presence * 100) + '%', background: presence < 1 ? 'var(--s2)' : 'var(--s1)' } }))));
      host.appendChild(row);
      if (kids) { buildTree(kids, inner, depth + 1, pathStr); host.appendChild(kids); }
    });
  }

  // ------------------------------------------------------------------ tab: fields
  function renderFields(body) {
    const grid = h('div', { class: 'grid' }); body.appendChild(grid);
    const rows = result.flat.map((r, i) => ({ ...r, i, pres: Math.round(r.presence * 100) }));
    grid.appendChild(card(null, table(rows, [
      { key: 'path', label: 'Field path', sortValue: (r) => r.i, render: (r) => h('span', { class: 'mono', style: { paddingLeft: (r.depth * 14) + 'px', fontWeight: r.depth ? 400 : 600 } }, r.path) },
      { key: 'label', label: 'Type', render: (r) => tpill(r.label, r.kind === 'scalar' ? r.type : r.type === 'array' ? 'array' : 'struct') },
      { key: 'nullable', label: 'Nullable', render: (r) => r.nullable ? h('span', { class: 'pill' }, 'nullable') : h('span', { class: 'subtle' }, 'required') },
      { key: 'pres', label: 'Presence', num: true, fmt: (v) => v + '%', bar: { max: 100, color: 'var(--s1)' } },
      { key: 'examples', label: 'Examples', sortable: false, render: (r) => h('span', { class: 'muted mono ellipsis', style: { display: 'inline-block', maxWidth: '360px' } }, (r.examples || []).join(' · ') || '—') },
      { key: 'conflict', label: 'Conflict', render: (r) => r.conflict ? badge('serious', r.conflict) : '' }
    ], { placeholder: 'Filter fields…', sort: { key: 'path', dir: 'asc' }, pageSize: 200 }), { span: 12, flush: true }));
  }

  // ------------------------------------------------------------------ tab: insights
  function renderInsights(body) {
    const grid = h('div', { class: 'grid' }); body.appendChild(grid);
    grid.appendChild(card('Lake readiness', Charts.gauge(result.score, { caption: 'How safely this schema maps to Spark, Athena, the Glue Data Catalog and Redshift.' }), { span: 4 }));
    grid.appendChild(card(`Findings (${result.insights.length})`, UI.findingsList(result.insights.map((i) => ({ ...i, location: i.path }))), { span: 8 }));
  }

  // ------------------------------------------------------------------ tab: drift
  function renderDrift(body) {
    const grid = h('div', { class: 'grid' }); body.appendChild(grid);
    const slot = (key, title) => {
      const ta = h('textarea', { class: 'input', rows: 10, placeholder: 'Paste JSON, JSON Lines or CSV…' }); ta.value = drift[key].text || '';
      ta.addEventListener('input', () => { drift[key] = { text: ta.value, source: 'Pasted' }; });
      return h('div', { class: 'stack', style: { gap: '8px' } },
        h('div', { class: 'row' }, h('b', null, title), h('span', { class: 'subtle ellipsis' }, drift[key].source || ''), h('span', { class: 'spacer' }),
          btn('Open file…', () => post('pickFile', { slot: key }), { sm: true }),
          result ? btn('Use current sample', () => { drift[key] = { text: result.text, source: result.source }; ta.value = result.text; }, { sm: true }) : null,
          btn('Sample', () => post('loadSample', { name: key === 'base' ? 'orders_api_response.json' : 'orders_v2.json', slot: key }), { sm: true })),
        ta);
    };
    grid.appendChild(card('Compare a baseline sample with a new one', [h('div', { class: 'drift-inputs' }, slot('base', 'Baseline (yesterday / v1)'), slot('next', 'New (today / v2)')),
      h('div', { class: 'row mt-12' }, btn('⇄ Compare schemas', () => {
        if (!drift.base.text.trim() || !drift.next.text.trim()) { UI.toast('Provide both samples'); return; }
        post('diff', { base: drift.base.text, next: drift.next.text, baseSource: drift.base.source, nextSource: drift.next.source });
      }, { kind: 'primary' }), h('span', { class: 'muted' }, 'Detects added, removed, widened and incompatible columns before they break your Glue / Athena tables.'))], { span: 12 }));
    if (!driftRes || driftRes.empty) return;
    const d = driftRes;
    const kp = kpis([
      { label: 'Compatibility', value: d.compatible ? 'Compatible' : 'Breaking', status: d.compatible ? 'good' : 'critical', foot: `${d.baseSource || 'baseline'} → ${d.nextSource || 'new'}` },
      { label: 'Breaking changes', value: fmt.num(d.breaking), status: d.breaking ? 'critical' : 'good', foot: 'removed or incompatible' },
      { label: 'Added', value: fmt.num(d.summary.added), foot: 'new columns' },
      { label: 'Removed', value: fmt.num(d.summary.removed), status: d.summary.removed ? 'critical' : '', foot: 'missing in new sample' },
      { label: 'Type changes', value: fmt.num(d.summary.changed), status: d.summary.changed ? 'warning' : '', foot: 'widened or changed' },
      { label: 'Nullability', value: fmt.num(d.summary.nullability), foot: 'optional ↔ required' }
    ]);
    kp.classList.add('span-12'); kp.style.marginTop = '0'; grid.appendChild(kp);
    grid.appendChild(card(`Changes (${d.changes.length})`, d.changes.length ? table(d.changes.map((c, i) => ({ ...c, i })), [
      { key: 'kind', label: 'Change', sortValue: (r) => (r.breaking ? 0 : 1) + r.kind, render: (r) => badge(CHANGE[r.kind].status, CHANGE[r.kind].label) },
      { key: 'path', label: 'Field', render: (r) => h('span', { class: 'mono' }, r.path) },
      { key: 'from', label: 'Before → after', sortable: false, render: (r) => h('span', { class: 'mono' }, r.from || '—', h('span', { class: 'arrow-chg' }, '→'), r.to || '—') },
      { key: 'breaking', label: 'Impact', render: (r) => r.breaking ? h('b', { style: { color: 'var(--critical-ink, var(--critical))' } }, 'Breaking') : h('span', { class: 'muted' }, 'Safe') },
      { key: 'note', label: 'Notes', render: (r) => h('span', { class: 'muted' }, r.note) }
    ], { sort: { key: 'kind', dir: 'asc' }, placeholder: 'Filter changes…' }) : empty('✓', 'Schemas are identical', 'No structural differences between the two samples.'), { span: 8, flush: true }));
    const guide = h('div', { class: 'stack' },
      h('div', { class: 'callout ' + (d.compatible ? 'good' : 'critical'), style: { marginTop: 0 } }, d.compatible ? 'The new sample can be appended to the existing table (enable mergeSchema for added columns).' : 'Writing the new sample into the existing table will fail or silently drop data.'),
      h('div', { class: 'muted' }, h('b', null, 'Spark / Delta: '), 'option("mergeSchema", "true") handles added columns and int → long widening only.'),
      h('div', { class: 'muted' }, h('b', null, 'Glue crawler: '), 'set SchemaChangePolicy UpdateBehavior=LOG to stop silent type changes on partitions.'),
      h('div', { class: 'muted' }, h('b', null, 'Athena (Parquet): '), 'columns are matched by name; removed columns read as NULL, changed types fail with HIVE_BAD_DATA.'),
      h('div', { class: 'muted' }, h('b', null, 'Iceberg: '), 'ALTER TABLE … ADD COLUMNS / ALTER COLUMN supports safe widening without rewrites.'));
    grid.appendChild(card('Evolution guidance', guide, { span: 4 }));
  }

  // ------------------------------------------------------------------ syntax highlight (tiny, per language)
  const KW = {
    python: /\b(from|import|class|def|return|None|True|False|Optional|List|Any)\b/g,
    sql: /\b(CREATE|EXTERNAL|TABLE|IF|NOT|EXISTS|PARTITIONED|BY|ROW|FORMAT|SERDE|WITH|SERDEPROPERTIES|STORED|AS|INPUTFORMAT|OUTPUTFORMAT|LOCATION|TBLPROPERTIES|USING|COPY|FROM|IAM_ROLE|DISTSTYLE|DISTKEY|SORTKEY|KEY|AUTO|NULL|PRIMARY|ENCODE|MSCK|REPAIR)\b/g,
    typescript: /\b(export|interface|type|string|number|boolean|null|unknown)\b/g,
    scala: /\b(case|class|import|Option|Seq|String|Int|Long|Double|Boolean|BigDecimal)\b/g
  };
  function highlight(code, lang) {
    const esc = (s) => s.replace(/[&<>]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;' }[c]));
    const kind = lang === 'jsonc' || lang === 'json' ? 'json' : lang;
    return code.split('\n').map((line) => {
      const cm = kind === 'python' ? line.match(/^(\s*)(#.*)$/) : line.match(/^(\s*)((--|\/\/).*)$/);
      if (cm) return esc(cm[1]) + '<span class="tok-c">' + esc(cm[2]) + '</span>';
      const parts = line.split(/("(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*')/);
      return parts.map((p, i) => {
        if (i % 2) return '<span class="tok-s">' + esc(p) + '</span>';
        let e = esc(p);
        if (kind === 'json') return e.replace(/\b(-?\d+(\.\d+)?|true|false|null)\b/g, '<span class="tok-n">$1</span>');
        if (KW[kind]) e = e.replace(KW[kind], '<span class="tok-k">$1</span>');
        if (kind === 'python') e = e.replace(/\b([A-Z][A-Za-z]+Type)\b/g, '<span class="tok-t">$1</span>');
        if (kind === 'sql') e = e.replace(/\b(string|int|bigint|double|boolean|date|timestamp|decimal|array|struct|map|VARCHAR|INTEGER|BIGINT|DOUBLE PRECISION|BOOLEAN|DATE|TIMESTAMP|SUPER|DECIMAL)\b/g, '<span class="tok-t">$1</span>');
        return e;
      }).join('');
    }).join('\n');
  }

  render();
  post('ready');
})();
