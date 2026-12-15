const test = require('node:test')
const assert = require('node:assert/strict')
const fs = require('node:fs')
const path = require('node:path')
const vm = require('node:vm')
const bundle = require('../build')
const schema = require('../preferences/preference.json').schema
const source = fs.readFileSync(path.join(__dirname, '../main.js'), 'utf8')

// Model only the metamodel fields used here. The native CLI checks serialization separately.
function load(name = 'shop', legacy = false) {
  const type = {
    Project: class {}, ERDDataModel: class {}, ERDDiagram: class {},
    ERDEntity: class {}, ERDColumn: class {}, Tag: class { static TK_STRING = 'string' }
  }
  const ids = new Map()
  const project = JSON.parse(fs.readFileSync(path.join(__dirname, '../samples', name + '.mdj')), (_, item) => {
    if (item?._id && type[item._type]) {
      const element = Object.assign(new type[item._type](), {
        ownedElements: [], tags: [], columns: [], length: '', author: ''
      }, item)
      ids.set(element._id, element)
      return element
    }
    return item
  })
  for (const item of ids.values()) {
    for (const key of ['referenceTo', '_parent']) {
      if (item[key]) item[key] = ids.get(item[key].$ref)
    }
  }
  const commands = {}
  const app = {
    project: { getProject: () => project },
    repository: { select: query => [...ids.values()].filter(item => '@' + item._type === query) },
    factory: { createModel({ parent, field, modelInitializer }) {
      const tag = new type.Tag()
      modelInitializer(tag)
      parent[field].push(tag)
      return tag
    } },
    preferences: { get: key => key === 'psqlddl.gen.legacyOutput' && !legacy ? false : schema[key].default },
    commands: { register: (id, fn) => { commands[id] = fn } },
    dialogs: {},
    elementPickerDialog: { showDialog: async () => ({ buttonId: 'ok', returnValue: project }) }
  }
  const context = { app, type, exports: {} }
  vm.runInNewContext(source, context)
  context.exports.init()
  return { app, commands, project, ids, type, generate: commands['psqlddl:export'] }
}

test('bundle is current and registers the menu commands without Node.js', () => {
  assert.equal(source, bundle())
  assert.doesNotMatch(source, /\brequire\(|showOpenDialog|writeFileSync|showSaveDialog/)
  const { commands, app } = load()
  for (const item of require('../menus/menu.json').menu[0].submenu[0].submenu) {
    if (item.command) assert.equal(typeof commands[item.command], 'function')
  }
  app.commands.execute = (...args) => args
  assert.deepEqual(commands['psqlddl:configure'](), ['application:preferences', 'psqlddl'])
})

test('diagram tables preserve the model, enum, schema, prefix and scoped references', () => {
  const { generate, ids } = load('employee_department')
  const status = [...ids.values()].find(c => c.type === 'enum')
  Object.freeze(status)
  const files = generate(null)
  assert.equal(Object.keys(files).length, 10)
  assert.deepEqual(files, generate())
  const structure = files['data_model_structure_create.sql']
  assert.match(structure, /CREATE TYPE public.str_empl_Status AS ENUM\('permanent', 'temporary'\)/)
  assert.match(structure, /Status public.str_empl_Status NOT NULL DEFAULT 'permanent'/)
  assert.match(structure, /REFERENCES accounts.usr_Account\(User_ID\)/)
  assert.match(structure, /Annual_Salary numeric\(16,2\)/)
  assert.match(files['schema_create.sql'], /CREATE SCHEMA accounts/)
  assert.doesNotMatch(files['data_model_workload_create.sql'], /ALTER TABLE public.str_/)
  assert.doesNotMatch(files['db_create.sql'], /undefined|LC_COLLATE/)
})

test('direct entities generate combined DDL, custom tags, code and a single database tag', () => {
  const { generate, project } = load()
  const files = generate(null)
  assert.deepEqual(files, generate())
  assert.equal(project.tags.length, 1)
  assert.equal(project.tags[0].value, 'crm_demo')
  assert.equal(Object.keys(files).length, 17)
  assert.equal(files['shop_ddl.sql'], files['shop_table_drop.sql'] + '\n\n' + files['shop_table_create.sql'])
  assert.match(files['shop_ddl.sql'], /CREATE SEQUENCE customer_seq;/)
  assert.match(files['shop_ddl.sql'], /CREATE INDEX customer_title/)
  assert.match(files['shop_ddl.sql'], /CONSTRAINT positive_id/)
  assert.match(files['entity/Customer.ts'], /contacts: Contact.Type\[\]/)
  assert.match(files['vo/Customer.ts'], /CustomerVO/)
  assert.match(files['converter/Customer.ts'], /srcRow\.contactId/)
  assert.match(files['dao/Contact.ts'], /Contact.version = \$\{entity.version\}/)
  assert.match(files['dao/Customer.ts'], /getSequenceId/)
  for (const dir of ['dao', 'converter', 'vo', 'entity']) assert.equal(files[dir + '/.gitignore'], '*.ts\n.gitignore')
})

test('SQL export creates sequences before all consumers and drops them after all tables', () => {
  const { commands, ids, project } = load('shop', true)
  const sql = commands['psqlddl:sql']
  ids.get('c').length = ''
  ids.get('c').tags.push({ name: 'default', value: "nextval('public.customer_seq')" })
  // The sequence can be declared on a different entity, later in the model.
  ids.get('e2').tags.push(ids.get('e').tags.shift())
  ids.get('dm').name = 'Order History'
  const legacy = sql()
  const files = sql({ legacyOutput: false })
  const ddl = files['order_history_ddl.sql']
  assert.equal(ddl, files['order_history_table_drop.sql'] + '\n\n' + files['order_history_table_create.sql'])
  assert.match(ddl, /DROP TABLE IF EXISTS public.Contact[\s\S]*DROP SEQUENCE IF EXISTS customer_seq;/)
  assert.match(ddl, /CREATE SEQUENCE customer_seq;[\s\S]*CREATE TABLE public.Customer[\s\S]*DEFAULT nextval\('public.customer_seq'\)/)
  assert.equal(ddl.match(/CREATE SEQUENCE/g).length, 1)
  assert.deepEqual(sql(), legacy)
  assert.equal(project.tags.length, 0)
  assert.ok(Object.keys(files).every(key => key.endsWith('.sql')))
})

test('diagram-owned sequences stay in the owning diagram scripts', () => {
  const { commands, project } = load('employee_department')
  const entity = project.ownedElements[0].ownedElements[0].ownedElements[0]
  entity.tags.push({ name: 'sequence#employee_seq', value: 'CREATE SEQUENCE employee_seq START 42' })
  const files = commands['psqlddl:sql']()
  assert.match(files['data_model_structure_create.sql'], /^CREATE SEQUENCE employee_seq START 42;[\s\S]*CREATE TABLE/)
  assert.match(files['data_model_structure_drop.sql'], /DROP TABLE[\s\S]*DROP SEQUENCE IF EXISTS employee_seq;/)
  assert.doesNotMatch(files['data_model_workload_create.sql'], /employee_seq/)
})

test('all seven settings reach the generator', () => {
  const { generate } = load()
  const files = generate({ collation: 'POSIX', owner: 'demo', tablespace: 't', encoding: 'BIG5',
    useTab: true, foreignKeyConstraint: false })
  assert.match(files['db_create.sql'], /\n\tWITH OWNER = demo\n\t\tENCODING = 'BIG5'\n\t\tTABLESPACE = t/)
  assert.match(files['db_create.sql'], /LC_COLLATE = 'POSIX'/)
  assert.doesNotMatch(files['shop_ddl.sql'], /FOREIGN KEY/)
  assert.match(generate({ indentSpaces: 2 })['db_create.sql'], /\n  WITH/)
  assert.throws(() => generate({ indentSpaces: -1 }), /Indent Spaces/)
})

test('a keyless table cannot generate an unrestricted update or delete', () => {
  const { generate, ids } = load()
  ids.get('c').primaryKey = false
  assert.doesNotMatch(generate()['dao/Customer.ts'], /function (del|update)\(/)
})

test('preview opens selected text, supports cancellation and reports failures', async () => {
  const { app, commands, ids, project } = load()
  const run = commands['psqlddl:preview']
  const shown = []
  app.dialogs.showTextDialog = async (...args) => shown.push(args)
  app.dialogs.showSelectDropdownDialog = async () => ({ buttonId: 'cancel' })
  await run()
  assert.equal(shown.length, 0)
  assert.equal(project.tags.length, 0)
  app.dialogs.showSelectDropdownDialog = async (_, options) => {
    assert.ok(options.every(item => item.value.endsWith('.sql')))
    return { buttonId: 'ok', returnValue: 'db_drop.sql' }
  }
  await run()
  assert.equal(shown[0][1], 'DROP DATABASE crm_demo;')
  app.toast = { error: error => shown.push(error) }
  ids.get('e2').name = 'Invalid!'
  await run()
  assert.match(shown[1], /Invalid table/)
})

test('composite collection keys and binary columns produce valid property expressions', () => {
  const { generate, ids } = load()
  ids.get('parent').primaryKey = true
  ids.get('s').type = 'BLOB'
  const files = generate()
  assert.match(files['converter/Customer.ts'], /JSON.stringify\(\[srcRow.contactId, srcRow.customerId\]\)/)
  assert.match(files['converter/Customer.ts'], /item.contactId !== destRow.contactId \|\| item.customerId !== destRow.customerId/)
  assert.match(files['entity/Customer.ts'], /title: new Uint8Array\(0\)/)
})

for (const [sample, cases] of Object.entries(require('./legacy-sha256.json'))) {
  for (const [mode, reference] of Object.entries(cases)) {
    test('StarUML 7.0.0 output matches for ' + sample + ' / ' + mode, () => {
      const { createHash } = require('node:crypto')
      const files = load(sample, true).generate(reference.options)
      const actual = Object.fromEntries(Object.entries(files).map(([name, text]) =>
        [name, createHash('sha256').update(text).digest('hex')]))
      assert.deepEqual(actual, reference.files)
    })
  }
}

test('the menu offers preview and settings, and the old generate ID creates no save request', () => {
  const { commands, project, app } = load()
  const menu = require('../menus/menu.json').menu[0].submenu[0].submenu
  assert.deepEqual(menu.filter(item => item.command).map(item => item.command),
    ['psqlddl:preview', 'psqlddl:configure'])
  app.preferences.set = () => assert.fail('unexpected write to preferences')
  assert.deepEqual(commands['psqlddl:generate'](), commands['psqlddl:sql']())
  assert.equal(project.tags.length, 0)
  assert.ok(commands['psqlddl:generate'](project)['entity/Customer.ts'])
})

test('corrected SQL terminates index and sequence tags once, preserving embedded semicolons', () => {
  const { commands, ids } = load('shop', true)
  const sql = commands['psqlddl:sql']
  const index = ids.get('index')
  const sequence = ids.get('seq')
  index.value += " WHERE title <> 'a;b'"
  sequence.value += ";\nCOMMENT ON SEQUENCE customer_seq IS 'a;b'"
  const expected = sql({ legacyOutput: false })
  assert.match(expected['shop_ddl.sql'], /WHERE title <> 'a;b';\n/)
  assert.match(expected['shop_ddl.sql'], /customer_seq;\nCOMMENT ON SEQUENCE customer_seq IS 'a;b';\n/)
  const [indexText, sequenceText] = [index.value, sequence.value]
  for (const suffix of [';', ';  \n', ';;', '; \t;\n']) {
    index.value = indexText + suffix
    sequence.value = sequenceText + suffix
    assert.deepEqual(sql({ legacyOutput: false }), expected)
    const legacy = sql()['shop_ddl.sql']
    assert.ok(legacy.includes(indexText + suffix + ';'))
    assert.ok(legacy.includes(sequenceText + suffix + ';'))
    assert.equal(index.value, indexText + suffix)
    assert.equal(sequence.value, sequenceText + suffix)
  }
})

// Reference output from staruml-controller 1220856, with just the timestamp removed.
test('Controller combined, create and drop scripts match the original bytes', () => {
  const { commands, project } = load()
  const { createHash } = require('node:crypto')
  const reference = {
    'ddl': 'd427a2c39fea8d05f7038d5bc331dca56bbc1c1d5e2032f83ba491ced038c8a8',
    'create': '71448b756a4d5c3982190fc24f8ea6d0b070e3c3fd3cea2a9daf2e42865d24a9',
    'drop': '0b13e6553e9a791b761cb48762b912b4a548547ce771e4c1cc88d651168e73b0'
  }
  for (const [part, digest] of Object.entries(reference)) {
    const files = commands['psqlddl:controller-sql']({ dataModelId: 'dm', part })
    const name = part === 'ddl' ? 'shop_ddl.sql' : 'shop_table_' + part + '.sql'
    assert.deepEqual(Object.keys(files), [name])
    const sql = files[name].replace(/^-- Date: \d{4}\/\d{1,2}\/\d{1,2} \d{1,2}:\d{2}:\d{2}$/m, '-- Date: ')
    assert.equal(createHash('sha256').update(sql).digest('hex'), digest)
  }
  assert.equal(project.tags.length, 0)
})

test('Controller preserves schema, column overrides, individual unique rules and FK indexes', () => {
  const { commands, ids } = load()
  ids.get('dm').tags.push({ name: 'Schema', value: 'sales' })
  ids.get('s').type = 'JSONB'
  ids.get('s').documentation = "title's note"
  ids.get('s').tags.push({ name: 'COLUMN', value: 'details' }, { name: 'default', value: "'{}'::jsonb" })
  ids.get('s').unique = true
  ids.get('c').unique = true
  ids.get('parent').unique = true
  ids.get('parent').tags.push({ name: 'check', value: 'customerId > 0' })
  const sql = commands['psqlddl:controller-sql']()['shop_ddl.sql']
  assert.ok(sql.includes('CREATE SCHEMA IF NOT EXISTS sales;'))
  assert.ok(sql.includes('DROP SEQUENCE IF EXISTS sales.customer_seq CASCADE;'))
  assert.ok(sql.includes('CREATE SEQUENCE sales.customer_seq;'))
  assert.ok(sql.includes("details jsonb NOT NULL DEFAULT '{}'::jsonb"))
  assert.ok(sql.includes('CHECK (customerId > 0)'))
  assert.ok(sql.includes('CREATE INDEX customer_title ON sales.Customer (title);'))
  assert.equal(sql.split(' ADD UNIQUE (').length - 1, 3)
  assert.ok(sql.includes('CREATE INDEX ON sales.Contact\n    (customerId);'))
  assert.ok(sql.includes('REFERENCES sales.Customer (id);'))
  assert.ok(sql.endsWith("COMMENT ON COLUMN sales.Customer.details IS 'title''s note';\n"))
})

test('Controller rejects missing models, duplicate names, unsupported parts and invalid paths', () => {
  const { commands, ids } = load()
  const sql = commands['psqlddl:controller-sql']
  assert.throws(() => sql({ dataModelId: 'absent' }), /No matching/)
  assert.throws(() => sql({ part: 'wrong' }), /Expected/)
  assert.throws(() => load('employee_department').commands['psqlddl:controller-sql'](), /No matching/)
  const dm = ids.get('dm')
  ids.set('second', { ...dm, _id: 'second', name: 'SHOP' })
  ids.set('third', { ...ids.get('e'), _id: 'third', _parent: ids.get('second') })
  assert.throws(() => sql(), /Duplicate/)
  assert.deepEqual(Object.keys(sql({ dataModelId: 'dm' })), ['shop_ddl.sql'])
  dm.name = '../Shop'
  assert.throws(() => sql({ dataModelId: 'dm' }), /Invalid/)
})

test('preview preferences preserve explicit legacy and corrected SQL output', () => {
  const { app, commands } = load()
  const get = app.preferences.get
  app.preferences.get = key => key === 'psqlddl.gen.controllerOutput' || get(key)
  assert.deepEqual(Object.keys(commands['psqlddl:sql']()), ['shop_ddl.sql'])
  assert.ok(commands['psqlddl:sql']({ legacyOutput: false })['db_create.sql'])
  assert.ok(commands['psqlddl:sql']({ legacyOutput: true })['db_create.sql'])
})

// Run the JavaScript block from the template. StarUML CLI tests cover EJS rendering.
function renderController(model, element = model.project, sql = model.commands['psqlddl:controller-sql']) {
  const template = fs.readFileSync(path.join(__dirname, '../controller-ddl.ejs'), 'utf8')
  const block = /^<%([\s\S]+)%><%- sql -%>\n$/.exec(template)
  assert.ok(block, 'Expected one raw SQL output tag and no extra newline')
  const app = { commands: { execute(id, options) {
    assert.equal(id, 'psqlddl:controller-sql')
    return sql(options)
  } } }
  return vm.runInNewContext(block[1] + '\nsql', { app, element, type: model.type })
}

test('Controller EJS emits raw SQL regardless of preferences and keeps the model unchanged', () => {
  for (const legacy of [true, false]) {
    const m = load('shop', legacy)
    m.ids.get('s').documentation = "A & B < C > D's"
    const sql = renderController(m)
    assert.ok(sql.startsWith('-- PostgreSQL DDL\n-- Generated by StarUML Controller\n'))
    assert.ok(sql.includes("IS 'A & B < C > D''s';"))
    assert.ok(sql.endsWith('\n'))
    assert.equal(m.project.tags.length, 0)
  }
})

test('Controller EJS passes the selected model ID and rejects missing or ambiguous outputs', () => {
  const m = load()
  const dm = m.ids.get('dm')
  m.ids.set('second', Object.assign(new m.type.ERDDataModel(), dm, { _id: 'second', name: 'Order History' }))
  m.ids.set('other', { ...m.ids.get('e2'), _id: 'other', _parent: m.ids.get('second') })
  assert.throws(() => renderController(m), /exactly one/)
  const sql = renderController(m, m.ids.get('second'))
  assert.match(sql, /CREATE TABLE public.Contact/)
  assert.doesNotMatch(sql, /CREATE TABLE public.Customer/)
  assert.throws(() => renderController(m, m.ids.get('e')), /Select a project/)
  assert.throws(() => renderController(m, dm, () => null), /Install/)
  assert.throws(() => renderController(m, dm, () => ({ 'other_ddl.sql': sql })), /Unexpected/)
  assert.throws(() => renderController(m, dm, () => ({ 'shop_ddl.sql': '{}' })), /Invalid/)
  assert.throws(() => renderController(load('employee_department')), /No matching/)
})
