'use strict';

const { createHash } = require('node:crypto');

const NAME = /^[A-Za-z0-9._:-]{1,64}$/;
const PREFIX = /^[A-Za-z0-9._:-]{1,100}$/;
const PATH = /^[A-Za-z_$][A-Za-z0-9_$]*(?:\.[A-Za-z0-9_$]+)*$/;
const TEMPLATE = /\{\{\s*([^{}]*?)\s*\}\}/g;
const MAX_KEY_BYTES = 200;
const TOKEN_UNSAFE = /[^A-Za-z0-9._:-]/g;

function flcError(code, message) {
  return Object.assign(new Error(message), { code });
}

/** FLC-CFG-2: limiter name, used inside the hash tag. */
function checkName(name) {
  if (typeof name !== 'string' || !NAME.test(name)) {
    throw flcError('FLC_NAME_INVALID', 'Limiter name must be 1-64 characters of A-Z, a-z, 0-9, ".", "_", ":" or "-"');
  }
  return name;
}

function checkPrefix(prefix) {
  if (typeof prefix !== 'string' || !PREFIX.test(prefix)) {
    throw flcError('FLC_PREFIX_INVALID', 'Key prefix must be 1-100 characters of A-Z, a-z, 0-9, ".", "_", ":" or "-"');
  }
  return prefix;
}

/**
 * FLC-CFG-3: the entity key part. Longer than 200 bytes, or containing characters that
 * would break the single hash tag contract of coord, it is replaced by its SHA-1.
 */
function normalizeEntity(value) {
  if (value === undefined || value === null) throw flcError('FLC_KEY_EMPTY', 'Key resolved to an empty value');
  let text;
  if (typeof value === 'string') text = value;
  else if (typeof value === 'number' || typeof value === 'boolean' || typeof value === 'bigint') text = String(value);
  else if (Buffer.isBuffer(value)) text = value.toString('utf8');
  else {
    try { text = JSON.stringify(value); } catch { throw flcError('FLC_KEY_INVALID', 'Key value cannot be serialized'); }
  }
  if (text === undefined || text.length === 0) throw flcError('FLC_KEY_EMPTY', 'Key resolved to an empty value');
  if (Buffer.byteLength(text) > MAX_KEY_BYTES || /[{}\s]/.test(text)) {
    return `sha1:${createHash('sha1').update(text).digest('hex')}`;
  }
  return text;
}

/** Splits a template into literal parts and dotted message paths; no JSONata. */
function parseTemplate(template) {
  if (typeof template !== 'string') throw flcError('FLC_KEY_INVALID', 'Key template must be a string');
  const parts = [];
  let last = 0;
  for (const match of template.matchAll(TEMPLATE)) {
    if (match.index > last) parts.push({ text: template.slice(last, match.index) });
    const path = match[1];
    if (!PATH.test(path)) throw flcError('FLC_KEY_INVALID', `Key template path "${path}" must be a dotted msg path`);
    parts.push({ path });
    last = match.index + match[0].length;
  }
  if (last < template.length) parts.push({ text: template.slice(last) });
  if (/\{\{|\}\}/.test(parts.filter((part) => part.text).map((part) => part.text).join(''))) {
    throw flcError('FLC_KEY_INVALID', 'Key template has an unbalanced {{ }} placeholder');
  }
  return parts;
}

function getPath(msg, path) {
  let current = msg;
  for (const segment of path.split('.')) {
    if (current === null || current === undefined) return undefined;
    if (typeof current !== 'object' && typeof current !== 'function') return undefined;
    if (!Object.hasOwn(current, segment) && !(segment in Object(current))) return undefined;
    current = current[segment];
  }
  return current;
}

/**
 * Builds a resolver for the TypedInput key field.
 * type 'msg': dotted path; type 'str': constant or template with {{path}}.
 */
function createKeyResolver(type, value) {
  if (type === 'msg') {
    if (typeof value !== 'string' || !PATH.test(value)) throw flcError('FLC_KEY_INVALID', 'Key msg property must be a dotted path');
    return (msg) => normalizeEntity(getPath(msg, value));
  }
  if (type === 'str') {
    const parts = parseTemplate(value || '');
    if (parts.length === 0) return () => { throw flcError('FLC_KEY_EMPTY', 'Key is empty'); };
    return (msg) => {
      let out = '';
      for (const part of parts) {
        if (part.text !== undefined) { out += part.text; continue; }
        const resolved = getPath(msg, part.path);
        if (resolved === undefined || resolved === null || resolved === '') {
          throw flcError('FLC_KEY_EMPTY', `Key placeholder {{${part.path}}} is empty`);
        }
        out += typeof resolved === 'object' && !Buffer.isBuffer(resolved) ? JSON.stringify(resolved) : String(resolved);
      }
      return normalizeEntity(out);
    };
  }
  throw flcError('FLC_KEY_INVALID', `Unsupported key type ${type}`);
}

/** FLC-CFG-2: redkern:flc:{<name>}:<kind>:<key> */
function stateKey(prefix, name, kind, entity) {
  const base = `${checkPrefix(prefix)}:{${checkName(name)}}:${kind}`;
  return entity === undefined ? base : `${base}:${entity}`;
}

function safeToken(value) {
  const token = String(value).replace(TOKEN_UNSAFE, '-').slice(0, 128);
  return token.length ? token : 'x';
}

module.exports = {
  checkName, checkPrefix, normalizeEntity, parseTemplate, getPath, createKeyResolver, stateKey, safeToken, flcError, MAX_KEY_BYTES
};
