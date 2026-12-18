import assert from 'node:assert';
import { copyFileSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import test from 'node:test';

import { platformPackageName, supportedPlatformPackages } from '../scripts/platform-packages.mjs';
import { setReleaseVersion } from '../scripts/set-release-version.mjs';

const releaseFiles = ['package.json', 'package-lock.json', 'Cargo.toml', 'Cargo.lock', 'README.md'];

function copyReleaseFiles(context) {
	const directory = mkdtempSync(path.join(tmpdir(), 'fulltext-release-version-'));
	context.after(() => rmSync(directory, { force: true, recursive: true }));
	for (const file of releaseFiles) {
		copyFileSync(new URL(`../${file}`, import.meta.url), path.join(directory, file));
	}
	// a refreshed lockfile records registry URLs, which a bump drops (tested below) and which would shift line counts
	const lockPath = path.join(directory, 'package-lock.json');
	const lock = JSON.parse(readFileSync(lockPath, 'utf8'));
	for (const [key, entry] of Object.entries(lock.packages)) {
		if (key.startsWith(`node_modules/${lock.name}-`)) {
			delete entry.resolved;
			delete entry.integrity;
		}
	}
	writeFileSync(lockPath, `${JSON.stringify(lock, null, '\t')}\n`);
	return directory;
}

function readReleaseFiles(directory) {
	return Object.fromEntries(releaseFiles.map((file) => [file, readFileSync(path.join(directory, file), 'utf8')]));
}

function changedLineCount(before, after) {
	const beforeLines = before.split('\n');
	const afterLines = after.split('\n');
	assert.strictEqual(afterLines.length, beforeLines.length);
	return afterLines.filter((line, index) => line !== beforeLines[index]).length;
}

test('setReleaseVersion moves the npm, lockfile, Cargo and README versions together', (context) => {
	const directory = copyReleaseFiles(context);
	const before = readReleaseFiles(directory);
	setReleaseVersion(directory, '99.0.1');
	const after = readReleaseFiles(directory);

	const manifest = JSON.parse(after['package.json']);
	const lock = JSON.parse(after['package-lock.json']);
	assert.strictEqual(manifest.version, '99.0.1');
	assert.strictEqual(lock.version, '99.0.1');
	assert.strictEqual(lock.packages[''].version, '99.0.1');
	for (const { triple } of supportedPlatformPackages) {
		const name = platformPackageName(manifest.name, triple);
		assert.strictEqual(manifest.optionalDependencies[name], '99.0.1');
		assert.strictEqual(lock.packages[''].optionalDependencies[name], '99.0.1');
		assert.strictEqual(lock.packages[`node_modules/${name}`].version, '99.0.1');
	}
	assert.match(after['Cargo.toml'], /^\[package\]\nname = "harper-fulltext"\nversion = "99\.0\.1"$/m);
	assert.match(after['Cargo.lock'], /^\[\[package\]\]\nname = "harper-fulltext"\nversion = "99\.0\.1"$/m);
	assert.match(after['README.md'], /^\*\*Embedded search engine: Tantivy \S+ · Wrapper version: 99\.0\.1\.\*\*$/m);
	assert.match(after['README.md'], /^\/\/ \{ packageVersion: '99\.0\.1', tantivyVersion: '[^']+' \}$/m);

	// only the version lines move: formatting is kept, and other crates that share the old number stay put
	const platformCount = supportedPlatformPackages.length;
	assert.strictEqual(changedLineCount(before['package.json'], after['package.json']), 1 + platformCount);
	assert.strictEqual(changedLineCount(before['package-lock.json'], after['package-lock.json']), 2 + 2 * platformCount);
	assert.strictEqual(changedLineCount(before['Cargo.toml'], after['Cargo.toml']), 1);
	assert.strictEqual(changedLineCount(before['Cargo.lock'], after['Cargo.lock']), 1);
	assert.strictEqual(changedLineCount(before['README.md'], after['README.md']), 2);
});

test('setReleaseVersion accepts a prerelease version', (context) => {
	const directory = copyReleaseFiles(context);
	setReleaseVersion(directory, '1.0.0-next.3');
	assert.strictEqual(JSON.parse(readFileSync(path.join(directory, 'package.json'), 'utf8')).version, '1.0.0-next.3');
	assert.match(readFileSync(path.join(directory, 'Cargo.toml'), 'utf8'), /^version = "1\.0\.0-next\.3"$/m);
	assert.match(readFileSync(path.join(directory, 'README.md'), 'utf8'), /Wrapper version: 1\.0\.0-next\.3\.\*\*$/m);
});

test("setReleaseVersion drops the previous version's registry URL and hash from platform lockfile entries", (context) => {
	const directory = copyReleaseFiles(context);
	const lockPath = path.join(directory, 'package-lock.json');
	const lock = JSON.parse(readFileSync(lockPath, 'utf8'));
	const entryKey = `node_modules/${platformPackageName(lock.name, supportedPlatformPackages[0].triple)}`;
	lock.packages[entryKey].resolved = 'https://registry.npmjs.org/old.tgz';
	lock.packages[entryKey].integrity = 'sha512-old';
	writeFileSync(lockPath, `${JSON.stringify(lock, null, '\t')}\n`);
	setReleaseVersion(directory, '99.0.1');
	const entry = JSON.parse(readFileSync(lockPath, 'utf8')).packages[entryKey];
	assert.strictEqual(entry.version, '99.0.1');
	assert.strictEqual(entry.resolved, undefined);
	assert.strictEqual(entry.integrity, undefined);
});

test('setReleaseVersion rejects a malformed version without writing', (context) => {
	const directory = copyReleaseFiles(context);
	const before = readReleaseFiles(directory);
	assert.throws(() => setReleaseVersion(directory, 'v1.0.0'), /Invalid release version v1\.0\.0/);
	for (const version of ['1.0.0-next.01', '1.0.0-next.', '01.0.0']) {
		assert.throws(() => setReleaseVersion(directory, version), /Invalid release version/);
	}
	assert.deepStrictEqual(readReleaseFiles(directory), before);
});

test('setReleaseVersion leaves every file unchanged when Cargo.lock lacks the crate', (context) => {
	const directory = copyReleaseFiles(context);
	const cargoLockPath = path.join(directory, 'Cargo.lock');
	writeFileSync(
		cargoLockPath,
		readFileSync(cargoLockPath, 'utf8').replace('name = "harper-fulltext"', 'name = "other"'),
	);
	const before = readReleaseFiles(directory);
	assert.throws(() => setReleaseVersion(directory, '99.0.1'), /Expected one harper-fulltext version entry/);
	assert.deepStrictEqual(readReleaseFiles(directory), before);
});

test('setReleaseVersion leaves every file unchanged when the README lacks a version statement', (context) => {
	const directory = copyReleaseFiles(context);
	const readmePath = path.join(directory, 'README.md');
	writeFileSync(readmePath, readFileSync(readmePath, 'utf8').replace('· Wrapper version: ', '· Wrapper: '));
	const before = readReleaseFiles(directory);
	assert.throws(() => setReleaseVersion(directory, '99.0.1'), /Expected one match of .*Wrapper version/);
	assert.deepStrictEqual(readReleaseFiles(directory), before);
});
