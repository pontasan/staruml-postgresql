// Combined DDL from staruml-controller, ddl-generator.js (1220856, MIT).
// Keep this format independent of the 2.0.4g and corrected SQL generators.
const PG_TYPE_MAP = {
    'CHAR': { pgType: 'char', hasLength: true },
    'VARCHAR': { pgType: 'varchar', hasLength: true },
    'TEXT': { pgType: 'text', hasLength: false },
    'CLOB': { pgType: 'text', hasLength: false },
    'BOOLEAN': { pgType: 'boolean', hasLength: false },
    'SMALLINT': { pgType: 'smallint', hasLength: false, serial: 'smallserial' },
    'INTEGER': { pgType: 'integer', hasLength: false, serial: 'serial' },
    'INT': { pgType: 'integer', hasLength: false, serial: 'serial' },
    'BIGINT': { pgType: 'bigint', hasLength: false, serial: 'bigserial' },
    'TINYINT': { pgType: 'smallint', hasLength: false },
    'FLOAT': { pgType: 'real', hasLength: false },
    'DOUBLE': { pgType: 'double precision', hasLength: false },
    'REAL': { pgType: 'real', hasLength: false },
    'DECIMAL': { pgType: 'numeric', hasLength: true },
    'NUMERIC': { pgType: 'numeric', hasLength: true },
    'DATE': { pgType: 'date', hasLength: false },
    'TIME': { pgType: 'time without time zone', hasLength: false },
    'DATETIME': { pgType: 'timestamp with time zone', hasLength: false },
    'TIMESTAMP': { pgType: 'timestamp without time zone', hasLength: false },
    'TIMESTAMPTZ': { pgType: 'timestamp with time zone', hasLength: false },
    'TEXT[]': { pgType: 'text[]', hasLength: false },
    'CHAR(2)[]': { pgType: 'char(2)[]', hasLength: false },
    'INT4RANGE': { pgType: 'int4range', hasLength: false },
    'DATERANGE': { pgType: 'daterange', hasLength: false },
    'INT8RANGE': { pgType: 'int8range', hasLength: false },
    'BLOB': { pgType: 'bytea', hasLength: false },
    'BINARY': { pgType: 'bytea', hasLength: false },
    'VARBINARY': { pgType: 'bytea', hasLength: false },
    'UUID': { pgType: 'uuid', hasLength: false },
    'JSON': { pgType: 'json', hasLength: false },
    'JSONB': { pgType: 'jsonb', hasLength: false },
    'XML': { pgType: 'xml', hasLength: false },
    'SERIAL': { pgType: 'serial', hasLength: false },
    'BIGSERIAL': { pgType: 'bigserial', hasLength: false }
}
function mapColumnType(col) {
    const upperType = (col.type || 'VARCHAR').toUpperCase()
    const mapping = PG_TYPE_MAP[upperType]
    if (!mapping) {
        return col.type || 'varchar'
    }

    // Auto-increment: length == -1 triggers serial override
    if (mapping.serial && (col.length === '-1' || col.length === -1)) {
        return mapping.serial
    }

    let pgType = mapping.pgType
    if (mapping.hasLength && col.length && col.length !== '' && col.length !== '-1') {
        pgType += '(' + col.length + ')'
    }
    return pgType
}

function tag(element, name) {
  const item = (element.tags || []).find(t => t.name && t.name.toLowerCase() === name)
  return item ? item.value : null
}

function nameOf(element, key) {
  return tag(element, key) || element.name.replace(/ /g, '_')
}

function schemaOf(model) {
  return tag(model, 'schema') || 'public'
}

// StarUML 8's QuickJS locale differs from the original Japanese desktop locale.
function timestamp(date) {
  const pad = value => String(value).padStart(2, '0')
  return date.getFullYear() + '/' + (date.getMonth() + 1) + '/' + date.getDate() +
    ' ' + date.getHours() + ':' + pad(date.getMinutes()) + ':' + pad(date.getSeconds())
}

function comment(kind, target, text) {
  const escaped = text.replace(/\\/g, '\\\\').replace(/'/g, "''")
  return 'COMMENT ON ' + kind + ' ' + target + " IS '" + escaped + "';"
}

function terminate(text) {
  const sql = text.trim()
  return sql.endsWith(';') ? sql : sql + ';'
}

function generate(model, entities, date, part) {
  const schema = schemaOf(model)
  const tableDrops = [], sequenceDrops = [], sequences = [], tables = []
  const uniques = [], fkIndexes = [], foreignKeys = [], indexes = [], comments = []
  for (const entity of entities) {
    const name = nameOf(entity, 'table')
    const table = schema + '.' + name
    tableDrops.push('DROP TABLE IF EXISTS ' + table + ' CASCADE;')
    if (entity.documentation) comments.push(comment('TABLE', table, entity.documentation))

    const definitions = [], keys = []
    for (const col of entity.columns || []) {
      const column = nameOf(col, 'column')
      const pgType = mapColumnType(col)
      let definition = '    ' + column + ' ' + pgType
      if (col.primaryKey || !col.nullable) definition += ' NOT NULL'
      const value = tag(col, 'default')
      if (!pgType.includes('serial') && value !== null) definition += ' DEFAULT ' + value
      const check = tag(col, 'check')
      if (check !== null) definition += ' CHECK (' + check + ')'
      definitions.push(definition)
      if (col.primaryKey) keys.push(column)
      if (col.unique) uniques.push('ALTER TABLE ' + table + ' ADD UNIQUE (' + column + ');')
      if (col.foreignKey) fkIndexes.push('CREATE INDEX ON ' + table + '\n    (' + column + ');')
      const ref = col.referenceTo
      if (ref && ref._parent) {
        const parent = ref._parent._parent
        const refSchema = parent instanceof type.ERDDataModel ? schemaOf(parent) : schema
        const target = refSchema + '.' + nameOf(ref._parent, 'table')
        foreignKeys.push('ALTER TABLE ' + table + ' ADD CONSTRAINT FK_' + name + '__' + column +
          ' FOREIGN KEY (' + column + ') REFERENCES ' + target + ' (' + nameOf(ref, 'column') + ');')
      }
      if (col.documentation) comments.push(comment('COLUMN', table + '.' + column, col.documentation))
    }
    if (keys.length) definitions.push('    PRIMARY KEY (' + keys.join(', ') + ')')

    for (const item of entity.tags || []) {
      if (!item.name || !item.value) continue
      if (item.name.startsWith('constraint')) definitions.push('    ' + item.value)
      if (item.name.startsWith('index#')) {
        indexes.push(terminate(item.value.replace(/\bON\s+(?!public\.|[\w]+\.)(\w+)/i, 'ON ' + schema + '.$1')))
      }
      if (item.name.startsWith('sequence#')) {
        let sql = item.value
        const match = sql.match(/CREATE\s+SEQUENCE\s+(?:IF NOT EXISTS\s+)?(\S+)/i)
        if (match) {
          let sequence = match[1]
          if (!sequence.includes('.')) {
            sequence = schema + '.' + sequence
            sql = sql.replace(/CREATE\s+SEQUENCE(\s+(?:IF NOT EXISTS\s+)?)/i, 'CREATE SEQUENCE$1' + schema + '.')
          }
          sequenceDrops.push('DROP SEQUENCE IF EXISTS ' + sequence + ' CASCADE;')
        }
        sequences.push(terminate(sql))
      }
    }
    tables.push('CREATE TABLE ' + table + ' (\n' + definitions.join(',\n') + '\n);\n')
  }

  const lines = ['-- PostgreSQL DDL', '-- Generated by StarUML Controller', '-- Date: ' + timestamp(date), '']
  function section(title, statements) {
    if (statements.length) lines.push('-- ' + title, ...statements, '')
  }
  if (part !== 'drop' && schema !== 'public') section('Schema', ['CREATE SCHEMA IF NOT EXISTS ' + schema + ';'])
  if (part !== 'create') {
    section('Drop sequences', sequenceDrops)
    section('Drop tables', tableDrops.reverse())
  }
  if (part !== 'drop') {
    section('Sequences', sequences)
    lines.push('-- Create tables', ...tables)
    section('Unique constraints', uniques)
    section('FK indexes', fkIndexes)
    section('Foreign key constraints', foreignKeys)
    section('Indexes', indexes)
    section('Comments', comments)
  }
  return lines.join('\n')
}

exports.sql = function (options = {}) {
  const { dataModelId, part = 'ddl' } = options || {}
  if (!['ddl', 'create', 'drop'].includes(part)) throw new Error('Expected ddl, create or drop.')
  const models = app.repository.select('@ERDDataModel')
  const entities = app.repository.select('@ERDEntity')
  const files = {}
  const date = new Date()
  for (const model of models) {
    if (dataModelId !== undefined && model._id !== dataModelId) continue
    const tables = entities.filter(e => e._parent && e._parent._id === model._id)
    if (!tables.length) continue
    const base = model.name.replace(/ /g, '_').toLowerCase()
    if (!base || /[\\/:*?"<>|\x00-\x1f]/.test(base)) throw new Error('Invalid data model name.')
    const filename = base + (part === 'ddl' ? '_ddl.sql' : '_table_' + part + '.sql')
    if (filename in files) throw new Error('Duplicate filename: ' + filename)
    files[filename] = generate(model, tables, date, part)
  }
  if (!Object.keys(files).length) throw new Error('No matching data model with directly owned entities.')
  return files
}
