/*
* Copyright (c) 2018 CubicA. All rights reserved.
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

class DDLGenerator {
	constructor(legacyOutput) {
		this.legacyOutput = legacyOutput;
		this.files = Object.create(null);
	}

	addFile(name, content) {
		if (!this.legacyOutput && name in this.files) {
			throw new Error("Multiple outputs named " + name);
		}
		this.files[name] = content;
	}

	tagStatement(value) {
		// Tags can contain several statements. Only normalize the final terminator.
		return (this.legacyOutput ? value : value.replace(/(;\s*)+$/, "")) + ";";
	}

	addTypeScript(directory, name, writer) {
		this.files[directory + "/.gitignore"] = "*.ts\n.gitignore";
		this.addFile(directory + "/" + name + ".ts", writer.getData());
	}

	/**
	 * Return Indent String based on options
	 * @param {Object} options
	 * @return {string}
	 */
	getIndentString(options) {
		return options.useTab ? "\t" : " ".repeat(this.legacyOutput && !options.indentSpaces ? 4 : options.indentSpaces);
	};

	/**
	 * Return Foreign Keys for an Entity
	 * @param {type.ERDEntity} elem
	 * @return {Array.<ERDColumn>}
	 */
	getIndexColumns(elem) {
		var keys = [];
		elem.columns.forEach(function (col) {
			var idxTag = codegen.tagByValue('index', col);
			if (idxTag) {
				keys.push(col);
			}
		});
		return keys;
	};

	dataType(elem, options) {
		var varLenFunc = function (elem, options) {
			const hasLength = options.legacyOutput ? elem.length.length : elem.length && elem.length !== "0";
			return hasLength ? "(" + elem.length + ")" : "";
		}
		var noLenFunc = function (elem, options) {
			return "";
		}
		var typeOf = function (type, lenFunc) {
			return function (elem, options) {
				return type + lenFunc(elem, options);
			}
		}
		var typeOfWithOverride = function (type, override, lenFunc) {
			return function (elem, options) {
				if (elem.length == -1) {
					return override + lenFunc(elem, options);
				} else {
					return type + lenFunc(elem, options);
				}
			}
		}

		var map = {
			VARCHAR: typeOf("varchar", varLenFunc),
			BOOLEAN: typeOf("boolean", noLenFunc),
			INTEGER: typeOfWithOverride("integer", "serial", noLenFunc),
			CHAR: typeOf("char", varLenFunc),
			BINARY: typeOf("bytea", noLenFunc),
			VARBINARY: typeOf("bytea", noLenFunc),
			BLOB: typeOf("bytea", noLenFunc),
			TEXT: typeOf("text", noLenFunc),
			SMALLINT: typeOfWithOverride("smallint", "smallserial", noLenFunc),
			BIGINT: typeOfWithOverride("bigint", "bigserial", noLenFunc),
			DECIMAL: typeOf("numeric", varLenFunc),
			NUMERIC: typeOf("numeric", varLenFunc),
			FLOAT: typeOf("real", noLenFunc),
			DOUBLE: typeOf("double precision", noLenFunc),
			BIT: typeOf("bit", varLenFunc),
			DATE: typeOf("date", noLenFunc),
			TIME: typeOf("time without time zone", noLenFunc),
			DATETIME: typeOf("timestamp with time zone", noLenFunc),
			TIMESTAMPTZ: typeOf("timestamp with time zone", noLenFunc),
			TIMESTAMP: typeOf("timestamp without time zone", noLenFunc),
			POINT: typeOf("point", noLenFunc),
			POLYGON: typeOf("polygon", noLenFunc),
			CIDR: typeOf("cidr", noLenFunc),
			INET: typeOf("inet", noLenFunc)
		};
		if (typeof map[elem.type] !== 'undefined') {
			return map[elem.type](elem, options);
		} else {
			return elem.type;
		}
	}

	/**
	 * Return DDL column string
	 * @param {type.ERDColumn} elem
	 * @param {Object} options
	 * @return {String}
	 */
	columnDeclaration(columnName, elem, comments, defaultValue, options, enumType) {
		var self = this;
		var line = columnName;
		var _type = enumType || self.dataType(elem, options);
		line += " " + _type;
		if (elem.primaryKey || !elem.nullable) {
			line += " NOT NULL";
		}
		if (_type.indexOf('serial') == -1) {
			line += defaultValue;
		}
		var documentation = elem.documentation;
		if (!!documentation) {
			comments.push({
				col: columnName,
				doc: codegen.asComment(documentation)
			});
		}
		return line;
	};


	/**
	 * Create indexes for Foreign Key columns
	 * @param {StringWriter} codeWriter
	 * @param {type.ERDEntity} elem
	 * @param {Object} options
	 */
	writeUserIndexes(codeWriter, tableName, elem, options) {
		var self = this,
			idxCols = self.getIndexColumns(elem);

		const idxDef = new Map();
		idxCols.forEach(function (col) {
			var idxTags = codegen.tagsByValue('index', col);
			var colName = self.columnName(col, options);
			idxTags.forEach(function (tag) {
				if (!idxDef.has(tag.name)) idxDef.set(tag.name, []);
				idxDef.get(tag.name).push({
					column: colName,
					idxName: tag.name,
					seq: tag.number,
					desc: tag.checked,
				});
			});
		});

		// v2.0.4g iterated an array keyed by tag name, so only array indices were emitted.
		const groups = options.legacyOutput
			? [...idxDef.keys()].filter(k => /^(0|[1-9][0-9]*)$/.test(k) && +k < 4294967295)
				.sort((a, b) => a - b).map(k => idxDef.get(k))
			: idxDef;
		groups.forEach(function (o) {
			var cols = [];
			// sort the index columns by seq
			o.sort((i1, i2) => (i1.seq > i2.seq ? 1 : (i1.seq < i2.seq ? -1 : 0)))
			o.forEach(function (obj) {
				if (obj.desc)
					cols.push(obj.column + " DESC");
				else
					cols.push(obj.column);
			});
			// generate the index
			var idxName = o[0].idxName;
			codeWriter.writeLine(" -- Index: " + idxName);
			codeWriter.writeLine("CREATE INDEX ON " + tableName);
			codeWriter.indent();
			codeWriter.writeLine("(" + cols.join(", ") + ");");
			codeWriter.outdent();
		});
		codeWriter.writeLine();
	};

	tableName(elem, options) {
		var tag = codegen.tag('table', elem);
		var dbName = '';
		if (tag) {
			dbName = tag.value;
		}
		if (!dbName) {
			dbName = codegen.replaceAll(elem.name, ' ', '_');
		}
		if (!codegen.isValidIdentifier(dbName)) {
			if (options.legacyOutput) { app.toast.error("Invalid table name: " + dbName); return ""; }
			throw new Error("Invalid table name: " + dbName + ". Set the table tag on " + elem.name);
		}
		return dbName;
	}

	columnName(elem, options) {
		var tag = codegen.tag('column', elem);
		var dbName = '';
		if (tag) {
			dbName = tag.value;
		}
		if (!dbName) {
			dbName = codegen.replaceAll(elem.name, ' ', '_');
		}
		if (!codegen.isValidIdentifier(dbName)) {
			if (options.legacyOutput) { app.toast.error("Invalid column name: " + dbName); return ""; }
			throw new Error("Invalid column name: " + dbName + ". Set the column tag on " + elem.name);
		}
		return dbName;
	}

	columnDefault(elem, options) {
		var tag = codegen.tag('default', elem);
		if (!tag) {
			return "";
		}

		var dbName = tag.value;
		return ' DEFAULT ' + dbName;
	}

	/**
	 * Write Table
	 * @param {StringWriter} codeWriter
	 * @param {type.ERDEntity} elem
	 * @param {Object} options
	 */
	generateTable(codeWriter, dropWriter, elem, options, schemaName, prefix, refs, sequences) {
		var self = this;
		var lines = [],
			primaryKeys = [],
			foreignKeys = [],
			foreignKeyCtr = [],
			uniques = [],
			comments = [],
			drop_enums = [];

		var tableName = prefix + self.tableName(elem, options);
		var table = schemaName + "." + tableName

		// Keep temporary SQL types out of the live model and its undo history.
		const enumTypes = new Map();
		elem.columns.forEach(function (col) {
			var _type = self.dataType(col, options);
			if (_type && _type.toLowerCase() === "enum") {
				var enums = codegen.stringTag(_type, col);
				if (enums) {
					var column = self.columnName(col, options);
					var typeName = table + "_" + column;
					var enumDecl = codegen.enumAsList(enums, options.legacyOutput);

					codeWriter.writeLine("CREATE TYPE " + typeName + " AS ENUM(" + enumDecl + ");\n");
					codeWriter.writeLine("CREATE CAST (CHARACTER VARYING AS " + typeName + ") WITH INOUT AS IMPLICIT;\n");
					enumTypes.set(col._id, typeName);
					drop_enums.push("DROP TYPE " + typeName + " CASCADE;");
				}
			}
		});

		// parse the tags in the table
		let constraintTags = [];
		let indexInstructions = [];
		let sequenceInstructions = [];
		const parseTag = tag => {
			let array = tag.name.split("#", 2);
			return {
				tag,
				instruction: array[0],
				targetName: array[1]
			}
		};
		elem.tags.forEach((item) => {
			if (item.name.startsWith('constraint')) constraintTags.push(item);
			else if (item.name.startsWith('index#')) indexInstructions.push(parseTag(item));
			else if (item.name.startsWith('sequence#')) sequenceInstructions.push(parseTag(item));
		});

		// Table
		codeWriter.writeLine("CREATE TABLE " + table + " (");
		codeWriter.indent();
		dropWriter.writeLine("DROP TABLE IF EXISTS " + table + " CASCADE;");
		// drop enums
		for (var i = 0, len = drop_enums.length; i < len; i++) {
			dropWriter.writeLine(drop_enums[i]);
		}

		// Columns
		elem.columns.forEach(function (col) {
			var column = self.columnName(col, options);
			if (column) {
				if (col.primaryKey) {
					primaryKeys.push(column);
				} else
					if (col.unique) {
						uniques.push(column);
					} else
						if (column && col.foreignKey && !col.primaryKey) {
							foreignKeys.push(column);
						}
				if (options.foreignKeyConstraint && col.referenceTo) {
					foreignKeyCtr.push(col);
				}
			}

			var defaultValue = self.columnDefault(col, options);
			column && lines.push(self.columnDeclaration(column, col, comments,
				defaultValue, options, enumTypes.get(col._id)));
		});

		// Primary Keys
		if (primaryKeys.length > 0) {
			lines.push("PRIMARY KEY (" + primaryKeys.join(", ") + ")");
		}

		// Constraints
		constraintTags.forEach(item => {
			lines.push(item.value);
		});

		// Write lines
		for (var i = 0, len = lines.length; i < len; i++) {
			codeWriter.writeLine(lines[i] + (i < len - 1 ? "," : ""));
		}

		codeWriter.outdent();
		codeWriter.writeLine(") WITHOUT OIDS;");
		codeWriter.writeLine();

		// uniques (combined?)
		if (uniques.length > 0) {
			codeWriter.writeLine("ALTER TABLE " + table);
			codeWriter.indent();
			codeWriter.writeLine("ADD UNIQUE (" + uniques.join(", ") + ");");
			codeWriter.outdent();
			codeWriter.writeLine();
		}

		if (foreignKeyCtr.length > 0) {
			for (var i = 0, len = foreignKeyCtr.length; i < len; i++) {
				var col = foreignKeyCtr[i];
				var colName = self.columnName(col, options);
				var refCol = col.referenceTo;
				var refColName = self.columnName(refCol, options);
				var refTableObj = refCol._parent;
				var refTableName = self.tableName(refTableObj, options);
				if (refTableObj._parent instanceof type.ERDDiagram) {
					var prefix = codegen.stringTag("prefix", refTableObj._parent)
					refTableName = prefix + refTableName;
				}

				var refSchemaName = self.schemaName(refTableObj._parent, options);
				refs.push("ALTER TABLE " + table + " ADD CONSTRAINT FK_" + tableName + "__" + colName
					+ " FOREIGN KEY (" + colName + ") REFERENCES " + refSchemaName + "." + refTableName
					+ "(" + refColName + ");");
			}
		}

		// generate simple FK indexes
		if (foreignKeys.length > 0) {
			for (var i = 0, len = foreignKeys.length; i < len; i++) {
				codeWriter.writeLine("CREATE INDEX ON " + table);
				codeWriter.indent();
				codeWriter.writeLine("(" + foreignKeys[i] + ");");
				codeWriter.outdent();
			}
			codeWriter.writeLine();
		}

		self.writeUserIndexes(codeWriter, table, elem, options);

		// generate indexes
		if (indexInstructions.length > 0) {
			indexInstructions.forEach(item => {
				codeWriter.writeLine(this.tagStatement(item.tag.value));
				dropWriter.writeLine("DROP INDEX IF EXISTS " + item.targetName + ";");
			});
			codeWriter.writeLine();
			dropWriter.writeLine();
		}

		// Only the compatibility mode emits sequences inline after each table.
		if (!options.legacyOutput) {
			sequences.push(...sequenceInstructions);
		} else if (sequenceInstructions.length > 0) {
			sequenceInstructions.forEach(item => {
				codeWriter.writeLine(this.tagStatement(item.tag.value));
				dropWriter.writeLine("DROP SEQUENCE IF EXISTS " + item.targetName + ";");
			});
			codeWriter.writeLine();
			dropWriter.writeLine();
		}

		var documentation = elem.documentation;
		if (!!documentation) {
			codeWriter.writeLine("COMMENT ON TABLE " + table);
			codeWriter.indent();
			codeWriter.writeLine("IS " + codegen.asComment(documentation) + ";");
			codeWriter.outdent();
		}
		comments.forEach(function (comment) {
			codeWriter.writeLine("COMMENT ON COLUMN " + table +
				"." + comment.col);
			codeWriter.indent();
			codeWriter.writeLine("IS " + comment.doc + ";");
			codeWriter.outdent();
		});
		(!documentation && comments.length == 0) || codeWriter.writeLine();
	};

	generateDatabase(elem, options) {
		const tag = codegen.tag('database', elem);
		const dbName = (tag && tag.value) || codegen.replaceAll(elem.name, ' ', '_');
		if (!codegen.isValidIdentifier(dbName)) {
			if (options.legacyOutput) { app.toast.warning("Invalid database name: " + dbName); return dbName.toLowerCase(); }
			throw new Error("Invalid database name: " + dbName + ". Set the database tag.");
		}
		var codeWriter = new codegen.CodeWriter(this.getIndentString(options));
		codeWriter.writeLine("-- Database: " + elem.name);
		codeWriter.writeLine("-- Author: " + elem.author);
		codeWriter.writeLine('CREATE DATABASE ' + dbName.toLowerCase());
		codeWriter.indent();
		codeWriter.writeLine("WITH OWNER = " + options.owner);
		codeWriter.indent();
		codeWriter.writeLine("ENCODING = '" + options.encoding + "'");
		codeWriter.writeLine("TABLESPACE = " + options.tablespace);

		// The old UI supplied collation but the generator read dbCollation.
		var collation = options.legacyOutput ? options.dbCollation : options.collation;
		if (collation !== 'default') {
			codeWriter.writeLine("LC_COLLATE = '" + collation + "'");
			codeWriter.writeLine("LC_CTYPE = '" + collation + "'");
		}
		codeWriter.writeLine("CONNECTION LIMIT = -1;");
		codeWriter.outdent();
		codeWriter.outdent();
		var documentation = elem.documentation;
		if (!!documentation) {
			codeWriter.writeLine();
			codeWriter.writeLine("COMMENT ON DATABASE " + dbName.toLowerCase());
			codeWriter.indent();
			codeWriter.writeLine("IS " + codegen.asComment(documentation) + ";");
		}

		this.addFile("db_create.sql", codeWriter.getData());

		codeWriter = new codegen.CodeWriter(this.getIndentString(options));
		codeWriter.writeLine('DROP DATABASE ' + dbName.toLowerCase() + ";");

		this.addFile("db_drop.sql", codeWriter.getData());
		return dbName.toLowerCase();
	}


	schemaName(elem, options) {
		if (elem instanceof type.ERDDiagram) {
			elem = elem._parent;
		}
		if (!(elem instanceof type.ERDDataModel)) {
			return 'public';
		}
		var dbName = codegen.stringTag('schema', elem);
		if (!dbName) {
			dbName = 'public';
		} else if (!codegen.isValidIdentifier(dbName)) {
			if (options.legacyOutput) { app.toast.warning("Invalid schema name: " + dbName); return dbName; }
			throw new Error("Invalid schema name: " + dbName);
		}
		return dbName;
	}

	generateSchema(elem, options) {
		var codeWriter = new codegen.CodeWriter(this.getIndentString(options));
		var dropWriter = new codegen.CodeWriter(this.getIndentString(options));
		var schemas = [];
		var self = this;
		elem.ownedElements.forEach(function (e) {
			if (e instanceof type.ERDDataModel) {

				var schemaName = self.schemaName(e, options).toLowerCase();
				var dataModelName = codegen.replaceAll(e.name, ' ', '_').toLowerCase();
				self.generateTables(e, options, schemaName, dataModelName);
				if (!options.sqlOnly) {
					self.generateEntity(e, options);
					self.generateVO(e, options);
					self.generateConverter(e, options);
					self.generateDao(e, options);
				}
				if (schemaName !== 'public' && schemas.indexOf(schemaName) == -1) {
					schemas.push(schemaName);
					codeWriter.writeLine("-- Schema for: " + e.name);
					codeWriter.writeLine('CREATE SCHEMA ' + schemaName);
					codeWriter.indent();
					codeWriter.writeLine("AUTHORIZATION " + options.owner + ";");
					codeWriter.outdent();
					var documentation = e.documentation;
					if (documentation) {
						codeWriter.writeLine();
						codeWriter.writeLine("COMMENT ON SCHEMA " + schemaName);
						codeWriter.indent();
						codeWriter.writeLine("IS " + codegen.asComment(documentation) + ";");
						codeWriter.outdent();
					}
					dropWriter.writeLine("DROP SCHEMA " + schemaName + ";");
				}
			}
		});
		if (codeWriter.hasContent()) {
			this.addFile("schema_create.sql", codeWriter.getData());
			this.addFile("schema_drop.sql", dropWriter.getData());
		}

		return true;
	}

	// Keep entity, VO and converter mappings together. User-defined SQL types
	// have no known JS representation until the consuming application defines it.
	convertType(column, voFlag) {
		const typeName = column.type.toUpperCase();
		if (this.legacyOutput && ['FLOAT', 'ENUM', 'TIME', 'BIT', 'CIDR', 'INET', 'DATETIME', 'TIMESTAMPTZ',
			'BINARY', 'VARBINARY', 'BLOB', 'BYTEA'].includes(typeName)) return '???';
		switch (typeName) {
			case 'BIGINT':
				if (column.primaryKey || column.foreignKey ||
					['version', 'createuser', 'updateuser'].includes(column.name.toLowerCase())) {
					return 'number';
				}
				return voFlag ? 'string' : 'number';
			case 'DECIMAL': case 'NUMERIC': case 'INTEGER': case 'INT':
			case 'INT2': case 'INT4': case 'DOUBLE': case 'FLOAT': case 'FLOAT4':
			case 'FLOAT8': case 'REAL': case 'SMALLINT':
			case 'SMALLSERIAL': case 'SERIAL': case 'BIGSERIAL':
				return voFlag ? 'string' : 'number';
			case 'BOOLEAN': case 'BOOL':
				return 'boolean';
			case 'ENUM': case 'TEXT': case 'VARCHAR': case 'CHAR': case 'CHARACTER':
			case 'TIME': case 'BIT': case 'CIDR': case 'INET':
				return 'string';
			case 'DATE': case 'DATETIME': case 'TIMESTAMPTZ': case 'TIMESTAMP':
				return voFlag ? 'string' : 'Date';
			case 'BINARY': case 'VARBINARY': case 'BLOB': case 'BYTEA':
				return 'Uint8Array';
			default:
				return this.legacyOutput ? '???' : 'unknown';
		}
	}

	initialValueByType(column, voFlag) {
		switch (this.convertType(column, voFlag)) {
			case '???': return '???';
			case 'number': return '0';
			case 'string': return "''";
			case 'boolean': return 'false';
			case 'Uint8Array': return 'new Uint8Array(0)';
			case 'Date': case 'unknown': return 'undefined';
		}
	}

	getConvertCode(column, toVOFlag) {
		const entityType = this.convertType(column, false);
		if (entityType === 'number' && this.convertType(column, true) === 'string') {
			return toVOFlag
				? { left: 'NumberUtils.formatNumber(', right: ')' }
				: { left: 'NumberUtils.parseNumber(', right: column.nullable ? ')' : ', 0)' };
		}
		if (entityType === 'Date') {
			const suffix = column.type.toUpperCase() === 'DATE' ? 'Date' : 'Time';
			return { left: 'DateUtils.' + (toVOFlag ? 'format' : 'parse') + suffix + '(', right: ')' };
		}
		return { left: '', right: '' };
	}

	toCamelCase(src) {
		if (!src || src.length === 0) {
			return '';
		}

		return src.charAt(0).toUpperCase() + src.slice(1);
	}

	generateEntity(elem, options) {
		var self = this;
		for (const diagram of elem.ownedElements) {
			if (!(diagram instanceof type.ERDEntity)) {
				continue;
			}

			const refList = [];
			for (const tag of diagram.tags) {
				if (tag.name.indexOf('ref#') === -1) {
					continue;
				}

				const entityName = tag.name.replaceAll('ref#', '').replaceAll('[', '').replaceAll(']', '');
				const isArray = tag.name.indexOf('[') !== -1;

				refList.push({
					entityName,
					isArray,
					field: tag.value
				})
			}

			// var prefix = codegen.stringTag("prefix", diagram);

			var entityWriter = new codegen.CodeWriter(self.getIndentString(options));

			if (refList.length !== 0) {
				for (const ref of refList) {
					if (ref.entityName.toLowerCase() === diagram.name.toLowerCase()) {
						continue;
					}

					entityWriter.writeLine(`import { ${ref.entityName} } from '@/lib/server/entity/${ref.entityName}';`);
				}
				entityWriter.writeLine(``);
			}

			entityWriter.writeLine(`export namespace ${diagram.name} {`);
			entityWriter.writeLine(``);

			entityWriter.writeLine(`    export type Type = {`);

			let hasPrimaryKey = false;
			for (let i = 0; i < diagram.columns.length; i++) {
				const column = diagram.columns[i];
				if (column.primaryKey) {
					hasPrimaryKey = true;
				}
			}

			for (let i = 0; i < diagram.columns.length; i++) {
				const column = diagram.columns[i];
				let isOptionalField = column.primaryKey || (!hasPrimaryKey && column.unique) || column.foreignKey || column.nullable
				let typeName = self.convertType(column, false);

				if (self.convertType(column, false) === 'Date') isOptionalField = true;

				entityWriter.writeLine(`        ${column.name}${isOptionalField ? '?' : ''}: ${typeName}${i !== diagram.columns.length - 1 || diagram.columns.length !== 0 ? ',' : ''}`);
			}

			if (refList.length !== 0) {
				entityWriter.writeLine(``);
				for (let i = 0; i < refList.length; i++) {
					const ref = refList[i];
					entityWriter.writeLine(`        ${ref.field}: ${ref.entityName}.Type${ref.isArray ? '[]' : ''}${i !== refList.length - 1 || ref.isArray ? ',' : ''}`);

					if (ref.isArray) {
						entityWriter.writeLine(`        remove${self.toCamelCase(ref.field)}: ${ref.entityName}.Type[]${i !== refList.length - 1 ? ',' : ''}`);
					}
				}
			}

			entityWriter.writeLine(`    }`);
			entityWriter.writeLine(``);

			entityWriter.writeLine(`    export function create(): ${diagram.name}.Type {`);
			entityWriter.writeLine(`        return {`);
			for (let i = 0; i < diagram.columns.length; i++) {
				const column = diagram.columns[i];
				let isOptionalField = column.primaryKey || (!hasPrimaryKey && column.unique) || column.foreignKey || column.nullable
				let emptyValue = self.initialValueByType(column, false);

				if (self.convertType(column, false) === 'Date') isOptionalField = true;

				if (isOptionalField) {
					continue;
				}

				entityWriter.writeLine(`            ${column.name}: ${emptyValue}${i !== diagram.columns.length - 1 || refList.length !== 0 ? ',' : ''}`);
			}

			if (refList.length !== 0) {
				entityWriter.writeLine(``);
				for (let i = 0; i < refList.length; i++) {
					const ref = refList[i];
					entityWriter.writeLine(`            ${ref.field}: ${ref.isArray ? '[]' : ref.entityName + '.create()'}${i !== refList.length - 1 || ref.isArray ? ',' : ''}`);

					if (ref.isArray) {
						entityWriter.writeLine(`            remove${self.toCamelCase(ref.field)}: []${i !== refList.length - 1 ? ',' : ''}`);
					}
				}
			}

			entityWriter.writeLine(`        }`);
			entityWriter.writeLine(`    }`);
			entityWriter.writeLine(``);

			entityWriter.writeLine(`}`);

			this.addTypeScript("entity", diagram.name, entityWriter);
		}
	}

	generateVO(elem, options) {
		var self = this;
		for (const diagram of elem.ownedElements) {
			if (!(diagram instanceof type.ERDEntity)) {
				continue;
			}

			const refList = [];
			for (const tag of diagram.tags) {
				if (tag.name.indexOf('ref#') === -1) {
					continue;
				}

				const entityName = tag.name.replaceAll('ref#', '').replaceAll('[', '').replaceAll(']', '');
				const isArray = tag.name.indexOf('[') !== -1;

				refList.push({
					entityName: `${entityName}`,
					isArray,
					field: tag.value
				})
			}

			// var prefix = codegen.stringTag("prefix", diagram);

			var entityWriter = new codegen.CodeWriter(self.getIndentString(options));

			if (refList.length !== 0) {
				for (const ref of refList) {
					if (ref.entityName.toLowerCase() === diagram.name.toLowerCase()) {
						continue;
					}

					entityWriter.writeLine(`import { ${ref.entityName}VO } from '@/lib/common/vo/entity/${ref.entityName}';`);
				}
				entityWriter.writeLine(``);
			}

			entityWriter.writeLine(`export namespace ${diagram.name}VO {`);
			entityWriter.writeLine(``);

			entityWriter.writeLine(`    export type Type = {`);

			let hasPrimaryKey = false;
			for (let i = 0; i < diagram.columns.length; i++) {
				const column = diagram.columns[i];
				if (column.primaryKey) {
					hasPrimaryKey = true;
				}
			}

			for (let i = 0; i < diagram.columns.length; i++) {
				const column = diagram.columns[i];
				let isOptionalField = column.primaryKey || (!hasPrimaryKey && column.unique) || column.foreignKey || column.nullable
				let typeName = self.convertType(column, true);

				entityWriter.writeLine(`        ${column.name}${isOptionalField ? '?' : ''}: ${typeName}${i !== diagram.columns.length - 1 || refList.length !== 0 ? ',' : ''}`);
			}

			if (refList.length !== 0) {
				entityWriter.writeLine(``);
				for (let i = 0; i < refList.length; i++) {
					const ref = refList[i];
					entityWriter.writeLine(`        ${ref.field}: ${ref.entityName}VO.Type${ref.isArray ? '[]' : ''}${i !== refList.length - 1 || ref.isArray ? ',' : ''}`);

					if (ref.isArray) {
						entityWriter.writeLine(`        remove${self.toCamelCase(ref.field)}: ${ref.entityName}VO.Type[]${i !== refList.length - 1 ? ',' : ''}`);
					}
				}
			}

			entityWriter.writeLine(`    }`);
			entityWriter.writeLine(``);

			entityWriter.writeLine(`    export function create(): ${diagram.name}VO.Type {`);
			entityWriter.writeLine(`        return {`);
			for (let i = 0; i < diagram.columns.length; i++) {
				const column = diagram.columns[i];
				let isOptionalField = column.primaryKey || (!hasPrimaryKey && column.unique) || column.foreignKey || column.nullable
				let emptyValue = self.initialValueByType(column, true);

				if (isOptionalField) {
					continue;
				}

				entityWriter.writeLine(`            ${column.name}: ${emptyValue}${i !== diagram.columns.length - 1 || refList.length !== 0 ? ',' : ''}`);
			}

			if (refList.length !== 0) {
				entityWriter.writeLine(``);
				for (let i = 0; i < refList.length; i++) {
					const ref = refList[i];
					entityWriter.writeLine(`            ${ref.field}: ${ref.isArray ? '[]' : ref.entityName + 'VO.create()'}${i !== refList.length - 1 || ref.isArray ? ',' : ''}`);

					if (ref.isArray) {
						entityWriter.writeLine(`            remove${self.toCamelCase(ref.field)}: []${i !== refList.length - 1 ? ',' : ''}`);
					}
				}
			}

			entityWriter.writeLine(`        }`);
			entityWriter.writeLine(`    }`);
			entityWriter.writeLine(``);

			entityWriter.writeLine(`}`);

			this.addTypeScript("vo", diagram.name, entityWriter);
		}
	}

	generateConverter(elem, options) {
		var self = this;

		const pkMapByEntityName = new Map();
		for (const diagram of elem.ownedElements) {
			if (!(diagram instanceof type.ERDEntity)) {
				continue;
			}

			let primaryKeyFields = [];
			for (let i = 0; i < diagram.columns.length; i++) {
				const column = diagram.columns[i];
				if (column.primaryKey) {
					primaryKeyFields.push(column.name);
				}
			}

			pkMapByEntityName.set(diagram.name.toLowerCase(), primaryKeyFields);
		}

		for (const diagram of elem.ownedElements) {
			if (!(diagram instanceof type.ERDEntity)) {
				continue;
			}

			let hasPrimaryKey = false;
			for (let i = 0; i < diagram.columns.length; i++) {
				const column = diagram.columns[i];
				if (column.primaryKey) {
					hasPrimaryKey = true;
				}
			}

			const refList = [];
			for (const tag of diagram.tags) {
				if (tag.name.indexOf('ref#') === -1) {
					continue;
				}

				const entityName = tag.name.replaceAll('ref#', '').replaceAll('[', '').replaceAll(']', '');
				const isArray = tag.name.indexOf('[') !== -1;

				refList.push({
					entityName: `${entityName}`,
					isArray,
					field: tag.value
				})
			}

			var writer = new codegen.CodeWriter(self.getIndentString(options));

			writer.writeLine(`import { ${diagram.name}VO } from '@/lib/common/vo/entity/${diagram.name}'`);
			writer.writeLine(`import { ${diagram.name} } from '@/lib/server/entity/${diagram.name}'`);
			if (refList.length !== 0) {
				writer.writeLine(`import { CollectionUtils } from '@/lib/common/utils/collection_utils';`)

				for (const ref of refList) {
					if (ref.entityName.toLowerCase() === diagram.name.toLowerCase()) {
						continue;
					}

					writer.writeLine(`import { ${ref.entityName}VO } from '@/lib/common/vo/entity/${ref.entityName}'`);
					writer.writeLine(`import { ${ref.entityName} } from '@/lib/server/entity/${ref.entityName}'`);
					writer.writeLine(`import { ${ref.entityName}Converter } from '@/lib/server/converter/${ref.entityName}'`);
				}
			}
			writer.writeLine(`import { DateUtils } from '@/lib/common/utils/date_utils'`);
			writer.writeLine(`import { NumberUtils } from '@/lib/common/utils/number_utils'`);
			writer.writeLine(``);

			writer.writeLine(`export namespace ${diagram.name}Converter {`);
			writer.writeLine(``);

			writer.writeLine(`    export function toVO(src: ${diagram.name}.Type): ${diagram.name}VO.Type {`);
			writer.writeLine(`        return {`);

			for (let i = 0; i < diagram.columns.length; i++) {
				const column = diagram.columns[i];
				const convToVO = self.getConvertCode(column, true);

				writer.writeLine(`            ${column.name}: ${convToVO.left}src.${column.name}${convToVO.right}${i !== diagram.columns.length - 1 || refList.length !== 0 ? ',' : ''}`);
			}

			if (refList.length !== 0) {
				writer.writeLine(``);

				for (let i = 0; i < refList.length; i++) {
					const ref = refList[i];
					if (ref.isArray) {
						writer.writeLine(`            ${ref.field}: src.${ref.field}.map((item) => ${ref.entityName}Converter.toVO(item)),`);
						writer.writeLine(`            remove${self.toCamelCase(ref.field)}: []${i !== refList.length - 1 ? ',' : ''}`);
					} else {
						writer.writeLine(`            ${ref.field}: ${ref.entityName}Converter.toVO(src.${ref.field})${i !== refList.length - 1 ? ',' : ''}`);
					}
				}
			}

			writer.writeLine(`        }`);
			writer.writeLine(`    }`);
			writer.writeLine(``);

			writer.writeLine(`    export function apply(src: ${diagram.name}VO.Type, dest: ${diagram.name}.Type) {`);
			for (let i = 0; i < diagram.columns.length; i++) {
				const column = diagram.columns[i];
				const convToVO = self.getConvertCode(column, false);

				// if (column.primaryKey) {
				// 	continue;
				// }
				// if (!hasPrimaryKey && column.unique) {
				// 	continue;
				// }
				// if (column.name === 'createUser' || column.name === 'updateUser' ||
				// 	column.name === 'creation' || column.name === 'modification' ||
				// 	column.name === 'deleteFlag') {
				// 	continue;
				// }

				writer.writeLine(`        dest.${column.name} = ${convToVO.left}src.${column.name}${convToVO.right}`);
			}

			if (refList.length !== 0) {
				writer.writeLine(``);

				for (let i = 0; i < refList.length; i++) {
					const ref = refList[i];
					if (ref.isArray) {
						const keyOwner = options.legacyOutput ? diagram.name : ref.entityName;
						const keys = pkMapByEntityName.get(keyOwner.toLowerCase());
						if (!options.legacyOutput && (!keys || !keys.length)) {
							throw new Error("Collection " + ref.field + " needs a primary key on " + ref.entityName);
						}
						const rowKey = row => {
							if (!keys.length) return '???';
							const parts = keys.map(key => row + "." + key);
							if (keys.length === 1 || options.legacyOutput) return parts.join("_");
							return "JSON.stringify([" + parts.join(", ") + "])";
						};
						const srcKey = rowKey("srcRow");
						const destKey = rowKey("destRow");
						const checks = keys.map(key => "item." + key + " !== destRow." + key);
						const codeForOnRemove = options.legacyOutput
							? checks.map((check, i) => check + (i < checks.length - 1 ? ' && ' : '') + ')').join('') || '???'
							: checks.join(" || ") + ")";

						writer.writeLine(`        dest.remove${self.toCamelCase(ref.field)} = []`)
						writer.writeLine(`        CollectionUtils.applyArray({`);
						writer.writeLine(`        	srcList: src.${ref.field},`);
						writer.writeLine(`        	destList: dest.${ref.field},`);
						writer.writeLine(`        	srcKey: (srcRow) => ${srcKey},`);
						writer.writeLine(`        	destKey: (destRow) => ${destKey},`);
						writer.writeLine(`        	onAdd: (srcRow) => {`);
						writer.writeLine(`        		const newRow = { ...${ref.entityName}.create() }`);
						writer.writeLine(`        		${ref.entityName}Converter.apply(srcRow, newRow)`);
						writer.writeLine(`        		dest.${ref.field}.push(newRow)`);
						writer.writeLine(`        	},`);
						writer.writeLine(`        	onApply: (srcRow, destRow) => {`);
						writer.writeLine(`        		${ref.entityName}Converter.apply(srcRow, destRow)`);
						writer.writeLine(`        	},`);
						writer.writeLine(`        	onRemove: (destRow) => {`);
						writer.writeLine(`        		dest.${ref.field} = dest.${ref.field}.filter((item) => ${codeForOnRemove}`);
						writer.writeLine(`        		dest.remove${self.toCamelCase(ref.field)}.push(destRow)`);
						writer.writeLine(`        	}`);
						writer.writeLine(`        })`);
						writer.writeLine(``);
					} else {
						writer.writeLine(`        ${ref.entityName}Converter.apply(src.${ref.field}, dest.${ref.field})`);
						writer.writeLine(``);
					}
				}
			}

			writer.writeLine(`    }`);
			writer.writeLine(``);

			writer.writeLine(`}`);

			this.addTypeScript("converter", diagram.name, writer);
		}
	}

	generateDao(elem, options) {
		var self = this;
		for (const diagram of elem.ownedElements) {
			if (!(diagram instanceof type.ERDEntity)) {
				continue;
			}

			// var prefix = codegen.stringTag("prefix", diagram);

			var daoWriter = new codegen.CodeWriter(self.getIndentString(options));

			// Header
			daoWriter.writeLine(`import { ${diagram.name} } from '@/lib/server/entity/${diagram.name}';`);
			daoWriter.writeLine(`import { ClientBase } from 'pg';`);
			daoWriter.writeLine(`import SQL, { SQLStatement } from 'sql-template-strings';`);
			daoWriter.writeLine(``);

			daoWriter.writeLine(`export namespace ${diagram.name}Dao {`);
			daoWriter.writeLine(``);

			let hasPrimaryKey = false;
			let hasUniqueKey = false;
			let hasVersion = false;
			let hasDeleteFlag = false;
			const pkColumns = [];
			const uniqueColumns = [];
			for (let i = 0; i < diagram.columns.length; i++) {
				const column = diagram.columns[i];
				if (column.name.toLowerCase() === 'version') {
					hasVersion = true
				}

				if (column.primaryKey) {
					hasPrimaryKey = true;
					pkColumns.push(column);
					uniqueColumns.push(column);
					continue;
				}

				if (column.unique) {
					hasUniqueKey = true;
					uniqueColumns.push(column);
				}

				if (column.name.toLowerCase() === 'deleteflag') {
					hasDeleteFlag = true;
				}
			}

			// SELECT
			daoWriter.writeLine(`    function baseQuery(): SQLStatement {`);
			daoWriter.writeLine(`        return SQL\``);
			daoWriter.writeLine(`            SELECT`);

			for (let i = 0; i < diagram.columns.length; i++) {
				const column = diagram.columns[i];

				daoWriter.writeLine(`                ${diagram.name}.${column.name} AS "${column.name}"${i !== diagram.columns.length - 1 ? ',' : ''}`);
			}
			daoWriter.writeLine(`            FROM`);
			daoWriter.writeLine(`                ${diagram.name}`);
			daoWriter.writeLine(`        \``);
			daoWriter.writeLine(`    }`);
			daoWriter.writeLine(``);

			// SELECT: getById or getByKey
			if (hasPrimaryKey || hasUniqueKey) {
				let args = '';

				if (hasPrimaryKey) {
					for (let i = 0; i < pkColumns.length; i++) {
						const columnName = pkColumns[i].name;

						args += `${columnName}: ${self.convertType(pkColumns[i], false)}${(pkColumns[i].nullable || pkColumns[i].primaryKey || pkColumns[i].foreignKey) ? ' | undefined' : ''}${i !== pkColumns.length - 1 ? ', ' : ''}`;
					}
				} else {
					for (let i = 0; i < uniqueColumns.length; i++) {
						const columnName = uniqueColumns[i].name;

						args += `${columnName}: ${self.convertType(uniqueColumns[i], false)}${i !== uniqueColumns.length - 1 ? ', ' : ''}`;
					}
				}

				daoWriter.writeLine(`    export async function ${hasPrimaryKey ? 'getById' : 'getByKey'}(client: ClientBase, ${args}): Promise<${diagram.name}.Type | undefined> {`);
				daoWriter.writeLine(`        const qres = await client.query(baseQuery().append(SQL\``);
				daoWriter.writeLine(`            WHERE`);

				if (hasPrimaryKey) {
					for (let i = 0; i < pkColumns.length; i++) {
						const columnName = pkColumns[i].name;
						daoWriter.writeLine(`                ${diagram.name}.${columnName} = \${${columnName}}${i !== pkColumns.length - 1 || hasDeleteFlag ? ' AND' : ''}`);
					}
				} else {
					for (let i = 0; i < uniqueColumns.length; i++) {
						const columnName = uniqueColumns[i].name;
						daoWriter.writeLine(`                ${diagram.name}.${columnName} = \${${columnName}}${i !== uniqueColumns.length - 1 || hasDeleteFlag ? ' AND' : ''}`);
					}
				}

				if (hasDeleteFlag) {
					daoWriter.writeLine(`                ${diagram.name}.deleteFlag = FALSE`);
				}

				daoWriter.writeLine(`        \`))`);
				daoWriter.writeLine(`        return qres.rowCount !== 0 ? qres.rows[0] : undefined`);
				daoWriter.writeLine(`    }`);
				daoWriter.writeLine(``);
			}

			// SELECT: listAll
			daoWriter.writeLine(`    export async function listAll(client: ClientBase): Promise<${diagram.name}.Type[]> {`);
			daoWriter.writeLine(`        const qres = await client.query(baseQuery().append(SQL\``);

			if (hasDeleteFlag) {
				daoWriter.writeLine(`            WHERE`);
				daoWriter.writeLine(`                ${diagram.name}.deleteFlag = FALSE`);
			}

			if (hasPrimaryKey) {
				if (pkColumns.length > 0) {
					daoWriter.writeLine(`            ORDER BY`);
				}

				for (let i = 0; i < pkColumns.length; i++) {
					const columnName = pkColumns[i].name;
					daoWriter.writeLine(`                ${diagram.name}.${columnName} ASC${i !== pkColumns.length - 1 ? ',' : ''}`);
				}
			} else {
				if (uniqueColumns.length > 0) {
					daoWriter.writeLine(`            ORDER BY`);
				}

				for (let i = 0; i < uniqueColumns.length; i++) {
					const columnName = uniqueColumns[i].name;
					daoWriter.writeLine(`                ${diagram.name}.${columnName} ASC${i !== uniqueColumns.length - 1 ? ',' : ''}`);
				}
			}
			daoWriter.writeLine(`        \`))`);
			daoWriter.writeLine(`        return qres.rows`);
			daoWriter.writeLine(`    }`);
			daoWriter.writeLine(``);

			// SEQUENCE
			for (const tag of diagram.tags) {
				if (tag.name.toLowerCase().indexOf('sequence#') === -1) {
					continue;
				}

				const seqName = tag.name.substring(tag.name.indexOf('#') + 1, tag.name.length);
				daoWriter.writeLine(`    export async function getSequenceId(client: ClientBase): Promise<number> {`);
				daoWriter.writeLine(`        const qres = await client.query(SQL\`SELECT NEXTVAL('${seqName}') AS "id"\`)`);
				daoWriter.writeLine(`        return qres.rows[0].id`);
				daoWriter.writeLine(`    }`);
				daoWriter.writeLine(``);
			}

			// INSERT
			daoWriter.writeLine(`    export async function insert(client: ClientBase, entity: ${diagram.name}.Type): Promise<number> {`);
			daoWriter.writeLine(`        const qres = await client.query(SQL\``);
			daoWriter.writeLine(`            INSERT INTO ${diagram.name} (`);
			for (let i = 0; i < diagram.columns.length; i++) {
				const column = diagram.columns[i];

				daoWriter.writeLine(`                ${column.name}${i !== diagram.columns.length - 1 ? ',' : ''}`);
			}
			daoWriter.writeLine(`            ) VALUES (`);
			for (let i = 0; i < diagram.columns.length; i++) {
				const column = diagram.columns[i];

				switch (column.name.toLowerCase()) {
					case 'creation':
						daoWriter.writeLine(`                NOW()${i !== diagram.columns.length - 1 ? ',' : ''}`);
						break;
					case 'modification':
						daoWriter.writeLine(`                NOW()${i !== diagram.columns.length - 1 ? ',' : ''}`);
						break;
					case 'version':
						daoWriter.writeLine(`                0${i !== diagram.columns.length - 1 ? ',' : ''}`);
						break;
					default:
						daoWriter.writeLine(`                \${entity.${column.name}}${i !== diagram.columns.length - 1 ? ',' : ''}`);
						break;
				}
			}
			daoWriter.writeLine(`            )`);
			daoWriter.writeLine(`        \`)`);
			daoWriter.writeLine(`        return qres.rowCount as number`);
			daoWriter.writeLine(`    }`);
			daoWriter.writeLine(``);

			const keys = hasPrimaryKey ? pkColumns : uniqueColumns;
			const updates = diagram.columns.filter(column =>
				!column.primaryKey && (hasPrimaryKey || !column.unique) &&
				!['creation', 'createuser'].includes(column.name.toLowerCase()));
			const writeWhere = () => {
				if (keys.length) daoWriter.writeLine(`            WHERE`);
				const predicates = keys.map(column => `${diagram.name}.${column.name} = \${entity.${column.name}}`);
				if (hasVersion) predicates.push(`${diagram.name}.version = \${entity.version}`);
				if (predicates.length) daoWriter.writeLine("                " + predicates.join(" AND\n                "));
				daoWriter.writeLine(`        \`)`);
				daoWriter.writeLine(`        return qres.rowCount as number`);
				daoWriter.writeLine(`    }`);
				daoWriter.writeLine();
			};

			if (options.legacyOutput || (keys.length && updates.length)) {
				daoWriter.writeLine(`    export async function update(client: ClientBase, entity: ${diagram.name}.Type): Promise<number> {`);
				daoWriter.writeLine(`        const qres = await client.query(SQL\``);
				daoWriter.writeLine(`            UPDATE`);
				daoWriter.writeLine(`                ${diagram.name}`);
				daoWriter.writeLine(`            SET`);
				updates.forEach((column, index) => {
					const name = column.name;
					let value = `\${entity.${name}}`;
					if (name.toLowerCase() === 'modification') value = 'NOW()';
					if (name.toLowerCase() === 'version') value = name + ' + 1';
					const more = options.legacyOutput ? column._id !== diagram.columns[diagram.columns.length - 1]._id : index < updates.length - 1;
					daoWriter.writeLine(`                ${name} = ${value}${more ? ',' : ''}`);
				});
				writeWhere();
			}

			if (options.legacyOutput || keys.length) {
				daoWriter.writeLine(`    export async function del(client: ClientBase, entity: ${diagram.name}.Type): Promise<number> {`);
				daoWriter.writeLine(`        const qres = await client.query(SQL\``);
				daoWriter.writeLine(`            DELETE`);
				daoWriter.writeLine(`            FROM`);
				daoWriter.writeLine(`                ${diagram.name}`);
				writeWhere();
			}

			daoWriter.writeLine(`}`);

			this.addTypeScript("dao", diagram.name, daoWriter);
		}
	}

	tableScripts(owner, options, schema, prefix, refs) {
		const create = new codegen.CodeWriter(this.getIndentString(options));
		const drop = new codegen.CodeWriter(this.getIndentString(options));
		const sequences = [];
		for (const entity of owner.ownedElements) {
			if (entity instanceof type.ERDEntity) {
				this.generateTable(create, drop, entity, options, schema, prefix, refs, sequences);
			}
		}
		for (const ref of refs) create.writeLine(ref);
		if (!create.hasContent()) return null;

		// A DEFAULT can reference a sequence declared by any table in this script.
		let preamble = "";
		if (sequences.length) {
			preamble = sequences.map(item => this.tagStatement(item.tag.value)).join("\n") + "\n\n";
			for (const item of sequences) {
				drop.writeLine("DROP SEQUENCE IF EXISTS " + item.targetName + ";");
			}
		}
		return { create: preamble + create.getData(), drop: drop.getData() };
	}

	generateTables(elem, options, schema, dataModelName) {
		const modelRefs = [];
		for (const diagram of elem.ownedElements) {
			if (!(diagram instanceof type.ERDDiagram)) continue;
			const prefix = codegen.stringTag("prefix", diagram);
			const scripts = this.tableScripts(diagram, options, schema, prefix, options.legacyOutput ? modelRefs : []);
			if (!scripts) continue;
			const diagName = codegen.replaceAll(diagram.name, ' ', '_').toLowerCase();
			this.addFile(dataModelName + "_" + diagName + "_create.sql", scripts.create);
			this.addFile(dataModelName + "_" + diagName + "_drop.sql", scripts.drop);
		}

		const scripts = this.tableScripts(elem, options, schema, '', []);
		if (scripts) {
			this.addFile(dataModelName + "_table_create.sql", scripts.create);
			this.addFile(dataModelName + "_table_drop.sql", scripts.drop);
			this.addFile(dataModelName + "_ddl.sql", scripts.drop + "\n\n" + scripts.create);
		}
	}

	generate(project, options, addTag) {
		const database = this.generateDatabase(project, options);
		this.generateSchema(project, options);
		if (addTag && !codegen.tag('database', project)) {
			codegen.addStringTag('database', project, database);
		}
		return this.files;
	}
}
