const { test } = require('node:test')
const assert = require('node:assert/strict')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const { verifyFiles, saveFiles } = require('../export')

const files = {
  'db_create.sql': '-- テスト\nCREATE DATABASE shop;',
  'db_drop.sql': 'DROP DATABASE shop;',
  'entity/.gitignore': '*.ts\n.gitignore',
  'entity/Customer.ts': 'export namespace Customer {}'
}

function directory(t) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'psqlddl-test-'))
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }))
  return dir
}

test('save validates every path before writing, including links and name collisions', t => {
  const dir = directory(t)
  for (const name of ['../bad.sql', 'entity/../../bad.ts', 'c:\\bad.sql', '/bad.sql', 'file.js', 'DB_CREATE.sql']) {
    assert.throws(() => saveFiles({ ...files, [name]: '' }, dir))
    assert.deepEqual(fs.readdirSync(dir), [])
  }
  if (process.platform !== 'win32') {
    fs.symlinkSync(dir, path.join(dir, 'entity'))
    assert.throws(() => saveFiles(files, dir), /directory/)
    assert.deepEqual(fs.readdirSync(dir), ['entity'])
  }
})

test('save preserves UTF-8 and existing ignore rules on regeneration', t => {
  const dir = directory(t)
  assert.equal(saveFiles(files, dir), 4)
  assert.equal(fs.readFileSync(path.join(dir, 'db_create.sql'), 'utf8'), files['db_create.sql'])
  assert.throws(() => saveFiles(files, dir), /exists/)
  const ignore = path.join(dir, 'entity/.gitignore')
  fs.writeFileSync(ignore, 'custom')
  assert.equal(saveFiles(files, dir, true), 3)
  assert.equal(fs.readFileSync(ignore, 'utf8'), 'custom')
})

test('verification detects changed, missing and extra files without writing', t => {
  const dir = directory(t)
  saveFiles(files, dir)
  assert.equal(verifyFiles(files, dir), 4)
  const modified = { ...files, 'db_create.sql': 'changed', 'other.sql': '' }
  delete modified['entity/.gitignore']
  assert.throws(() => verifyFiles(modified, dir), error =>
    /Changed: db_create.sql/.test(error.message) && /Only in reference: entity/.test(error.message) &&
    /Only in new output: other.sql/.test(error.message))
  assert.equal(verifyFiles(files, dir), 4)
})
