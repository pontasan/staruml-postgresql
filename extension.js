/*
* Copyright (c) 2014 MKLab. All rights reserved.
*
* Permission is hereby granted, free of charge, to any person obtaining a
* copy of this software and associated documentation files (the "Software"),
* to deal in the Software without restriction, including without limitation
* the rights to use, copy, modify, merge, publish, distribute, sublicense,
* and/or sell copies of the Software, and to permit persons to whom the
* Software is furnished to do so, subject to the following conditions:
*
* The above copyright notice and this permission notice shall be included in
* all copies or substantial portions of the Software.
*
* THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
* IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
* FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
* AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
* LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
* FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
* DEALINGS IN THE SOFTWARE.
*
*/


function getGenOptions() {
  const options = {}
  for (const key of ['legacyOutput', 'owner', 'tablespace', 'encoding', 'collation', 'foreignKeyConstraint', 'useTab', 'indentSpaces']) {
    options[key] = app.preferences.get('psqlddl.gen.' + key)
  }
  return options
}

// The same synchronous command is used by the UI, Script Console and CLI.
function exportFiles(options, project = app.project.getProject(), addTag = true) {
  if (!(project instanceof type.Project)) throw new Error('Open a StarUML project first.')
  const settings = { ...getGenOptions(), ...options }
  if (!Number.isInteger(settings.indentSpaces) || settings.indentSpaces < 0 || settings.indentSpaces > 64) {
    throw new Error('Indent Spaces must be an integer between 0 and 64.')
  }
  return new DDLGenerator(settings.legacyOutput).generate(project, settings, addTag)
}


function exportSql(options) {
  const settings = { sqlOnly: true }
  if (typeof options?.legacyOutput === 'boolean') settings.legacyOutput = options.legacyOutput
  const files = exportFiles(settings, app.project.getProject(), false)
  if (!Object.keys(files).length) throw new Error('No SQL files generated. Check the database and table names.')
  return files
}

function requestSql() {
  try {
    const filename = app.project.getFilename()
    if (!filename) throw new Error('Save your project as an MDJ file before exporting SQL.')
    const files = exportSql()
    const request = [Date.now(), codegen.fingerprint(filename.normalize()), codegen.sqlFingerprint(files)]
    app.preferences.set(codegen.sqlRequestKey, request.join(':'))
    app.toast.info('Requested ' + Object.keys(files).length + ' SQL files. Check Export.command for the result. Start it first in Tools mode.')
    return true
  } catch (error) {
    app.toast.error(error.message)
    return false
  }
}

async function previewSql() {
  try {
    const files = exportSql()
    const options = Object.keys(files).map(name => ({ text: name, value: name }))
    const result = await app.dialogs.showSelectDropdownDialog('Preview a SQL file', options)
    if (result.buttonId === 'ok') await app.dialogs.showTextDialog(result.returnValue, files[result.returnValue])
  } catch (error) {
    app.toast.error(error.message)
  }
}

function init() {
  app.commands.register('psqlddl:generate', (project, path, options) => {
    if (!project && !path) return requestSql()
    if (path) app.toast.warning('StarUML 8 returned file contents. Use export.js to save them.')
    return exportFiles(options, project || app.project.getProject())
  }, 'PostgreSQL DDL: Generate DDL files')
  app.commands.register('psqlddl:preview', previewSql, 'PostgreSQL DDL: Preview SQL')
  app.commands.register('psqlddl:sql', exportSql)
  app.commands.register('psqlddl:export', options => exportFiles(options))
  app.commands.register('psqlddl:configure', () => app.commands.execute('application:preferences', 'psqlddl'),
    'PostgreSQL DDL: Configure')
}

exports.init = init
