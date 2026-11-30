import { digestSize } from "./reapi.js";
export const maxOutputBytes = 32 * 1024 * 1024;
export const maxOutputNodes = 10_000;
export const maxOutputDepth = 64;
const encoder = new TextEncoder();
export function compareNames(left, right) {
    const a = encoder.encode(left);
    const b = encoder.encode(right);
    for (let index = 0; index < Math.min(a.length, b.length); index++) {
        if (a[index] !== b[index])
            return a[index] - b[index];
    }
    return a.length - b.length;
}
function varint(value) {
    const bytes = [];
    while (value >= 128) {
        bytes.push((value % 128) | 128);
        value = Math.floor(value / 128);
    }
    bytes.push(value);
    return new Uint8Array(bytes);
}
function concat(fields) {
    const size = fields.reduce((total, field) => total + field.length, 0);
    const result = new Uint8Array(size);
    let offset = 0;
    for (const field of fields) {
        result.set(field, offset);
        offset += field.length;
    }
    return result;
}
function field(tag, content) {
    return concat([varint(tag * 8 + 2), varint(content.length), content]);
}
function node(name, digest) {
    const size = digestSize(digest);
    const serialized = field(1, encoder.encode(digest.hash));
    return concat([
        field(1, encoder.encode(name)),
        field(2, size ? concat([serialized, varint(2 * 8), varint(size)]) : serialized),
    ]);
}
export function encodeDirectory(files, directories, symlinks) {
    return concat([
        ...files.map(file => {
            const data = node(file.name, file.digest);
            return field(1, file.executable ? concat([data, varint(4 * 8), varint(1)]) : data);
        }),
        ...directories.map(directory => field(2, node(directory.name, directory.digest))),
        ...symlinks.map(link => field(3, concat([
            field(1, encoder.encode(link.name)),
            field(2, encoder.encode(link.target)),
        ]))),
    ]);
}
export function encodeTree(root, children) {
    return concat([field(1, root), ...children.map(directory => field(2, directory))]);
}
