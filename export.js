// Optional Node.js helper for multi-file SQL and TypeScript exports.
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const { execFileSync } = require('node:child_process')

function fromModel(model, sqlOnly = false) {
  const macApp = fs.existsSync('/Applications/StarUML8.app') ? 'StarUML8' : 'StarUML'
  const cli = process.env.STARUML_CLI || (process.platform === 'darwin'
    ? '/Applications/' + macApp + '.app/Contents/MacOS/StarUML' : 'staruml')
  const temp = fs.mkdtempSync(path.join(os.tmpdir(), 'psqlddl-'))
  try {
    const output = path.join(temp, 'files.json')
    execFileSync(cli, ['ejs', path.resolve(model), '-t', path.join(__dirname, sqlOnly ? 'sql.ejs' : 'export.ejs'), '-o', output],
      { stdio: ['ignore', 'ignore', 'inherit'] })
    if (!fs.existsSync(output)) throw new Error('StarUML returned no output. Check the model and extension installation.')
    return JSON.parse(fs.readFileSync(output, 'utf8'))
  } finally {
    fs.rmSync(temp, { recursive: true, force: true })
  }
}

function saveFiles(files, destination, overwrite = false) {
  if (!files || typeof files !== 'object' || Array.isArray(files) || !Object.keys(files).length) {
    throw new Error('Expected PostgreSQL DDL files. Check that the v8 extension is installed.')
  }
  const root = path.resolve(destination)
  const seen = new Set()
  const pending = []
  for (const [name, text] of Object.entries(files)) {
    if (typeof text !== 'string' || /[\\:*?"<>|\x00-\x1f]/.test(name) ||
        !/^(?:[^/]+\.sql|(?:entity|vo|converter|dao)\/(?:[^/]+\.ts|\.gitignore))$/.test(name)) {
      throw new Error('Unexpected output path or content: ' + name)
    }
    const key = name.normalize().toLowerCase()
    if (seen.has(key)) throw new Error('Duplicate filename: ' + name)
    seen.add(key)
    const target = path.join(root, name)
    const parent = path.dirname(target)
    const folder = fs.lstatSync(parent, { throwIfNoEntry: false })
    if (folder && !folder.isDirectory()) throw new Error('Expected a directory: ' + parent)
    const existing = fs.lstatSync(target, { throwIfNoEntry: false })
    if (existing) {
      if (!existing.isFile() || existing.nlink !== 1) throw new Error('Unsafe target: ' + target)
      if (path.basename(name) === '.gitignore') continue
      if (!overwrite) throw new Error('File exists: ' + target + '. Use --overwrite to replace generated files.')
    }
    pending.push({ target, text })
  }

  for (const { target, text } of pending) {
    fs.mkdirSync(path.dirname(target), { recursive: true })
    fs.writeFileSync(target, text, { flag: overwrite ? 'w' : 'wx' })
  }
  return pending.length
}

// The expected folder must contain only the files from one legacy export.
function verifyFiles(files, directory) {
  const names = new Set(Object.keys(files))
  const differences = []
  function walk(dir, prefix) {
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const name = prefix + entry.name
      const target = path.join(dir, entry.name)
      if (entry.isDirectory()) walk(target, name + '/')
      else if (!entry.isFile() || !names.delete(name)) differences.push('Only in reference: ' + name)
      else if (!fs.readFileSync(target).equals(Buffer.from(files[name], 'utf8'))) differences.push('Changed: ' + name)
    }
  }
  walk(directory, '')
  for (const name of names) differences.push('Only in new output: ' + name)
  if (differences.length) throw new Error(differences.join('\n'))
  return Object.keys(files).length
}

function main(args) {
  const [source, directory, ...flags] = args
  const valid = ['--sql-only', '--overwrite', '--verify']
  if (!source || !directory || flags.some(flag => !valid.includes(flag)) ||
      (flags.includes('--verify') && flags.includes('--overwrite'))) {
    throw new Error('Usage: node export.js model.mdj directory [--sql-only] [--overwrite|--verify]')
  }
  if (!/\.mdj$/i.test(source) || !fs.statSync(source).isFile()) throw new Error('Select a saved MDJ file.')
  const overwrite = flags.includes('--overwrite')
  const files = fromModel(source, flags.includes('--sql-only'))
  if (flags.includes('--verify')) {
    console.log('Identical files: ' + verifyFiles(files, directory))
    return
  }
  return writeOutput(files, directory, overwrite)
}

function writeOutput(files, directory, overwrite) {
  if (files?.['db_create.sql']?.includes("LC_COLLATE = 'undefined'")) {
    console.warn('Legacy output contains an undefined locale. Review the generated SQL before use.')
  }
  for (const [name, body] of Object.entries(files || {})) {
    if (name.startsWith('dao/') && typeof body === 'string' && /DELETE\s+FROM\s+\S+\s+`/.test(body)) {
      console.warn('Legacy DAO has an unqualified DELETE in ' + name + '. Define a key before using this DAO.')
    }
  }
  const count = saveFiles(files, directory, overwrite)
  console.log('Saved ' + count + ' files in ' + path.resolve(directory))
  return count
}

if (require.main === module) {
  try {
    main(process.argv.slice(2))
  } catch (error) {
    console.error(error.message)
    process.exitCode = 1
  }
}
module.exports = { saveFiles, verifyFiles }
