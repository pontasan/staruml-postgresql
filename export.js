// Run with Node.js outside StarUML. Only this process has filesystem access.
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const { execFileSync } = require('node:child_process')

const { sqlRequestKey, fingerprint, sqlFingerprint } = require('./codegen-utils')

function fromModel(model, sqlOnly = false) {
  const cli = process.env.STARUML_CLI || (process.platform === 'darwin'
    ? '/Applications/StarUML8.app/Contents/MacOS/StarUML' : 'staruml')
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

function preferencesFile() {
  const home = os.homedir()
  const roots = {
    darwin: path.join(home, 'Library', 'Application Support'),
    linux: process.env.XDG_CONFIG_HOME || path.join(home, '.config'),
    win32: process.env.APPDATA
  }
  return path.join(roots[process.platform], 'StarUML', 'preferences.json')
}

function readRequest(filename) {
  // Read only the export marker. Never accept input or output paths from preferences.
  return JSON.parse(fs.readFileSync(filename, 'utf8'))[sqlRequestKey]
}

function writeSqlRequest(request, model, directory, overwrite, generate = fromModel) {
  if (typeof request !== 'string') return 0
  const [time, project, expected] = request.split(':')
  if (!/^\d+$/.test(time) || !expected || project !== fingerprint(path.resolve(model).normalize())) return 0
  const files = generate(model, true)
  if (Object.keys(files).some(name => !name.endsWith('.sql')) || sqlFingerprint(files) !== expected) {
    throw new Error('SQL differs from the open model. Save the MDJ and run Generate DDL files again.')
  }
  return writeOutput(files, directory, overwrite)
}

function watchSql(model, directory, overwrite) {
  const prefs = preferencesFile()
  let previous = readRequest(prefs)
  console.log('Ready for Tools > PostgreSQL DDL > Generate DDL files.')
  console.log('Model:', path.resolve(model), '\nOutput:', path.resolve(directory), '\nPress Ctrl+C to stop.')
  // A normal save or a stale marker from an earlier session must never trigger an export.
  let problem
  const timer = setInterval(() => {
    try {
      const request = readRequest(prefs)
      if (!request || request === previous) return
      previous = request
      problem = undefined
      writeSqlRequest(request, model, directory, overwrite)
    } catch (error) {
      if (error.message !== problem) console.error(error.message)
      problem = error.message
    }
  }, 500)
  return timer
}

function main(args) {
  const [source, directory, ...flags] = args
  const valid = ['--sql-only', '--watch', '--overwrite', '--verify']
  if (!source || !directory || flags.some(flag => !valid.includes(flag)) ||
      (flags.includes('--verify') && (flags.includes('--watch') || flags.includes('--overwrite')))) {
    throw new Error('Usage: node export.js model.mdj directory [--sql-only|--watch] [--overwrite|--verify]')
  }
  if (!/\.mdj$/i.test(source) || !fs.statSync(source).isFile()) throw new Error('Select a saved MDJ file.')
  const overwrite = flags.includes('--overwrite')
  if (flags.includes('--watch')) return watchSql(source, directory, overwrite)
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
module.exports = { saveFiles, verifyFiles, writeSqlRequest }
