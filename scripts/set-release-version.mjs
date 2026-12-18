import { readFileSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

import { platformPackageName, supportedPlatformPackages, validateRootManifest } from './platform-packages.mjs';

const crateName = 'harper-fulltext';
// SemVer 2.0.0 without build metadata, which Cargo also accepts
const versionPattern =
	/^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-(?:0|[1-9]\d*|\d*[A-Za-z-][0-9A-Za-z-]*)(?:\.(?:0|[1-9]\d*|\d*[A-Za-z-][0-9A-Za-z-]*))*)?$/;

function readJson(filePath) {
	return JSON.parse(readFileSync(filePath, 'utf8'));
}

function formatJson(value) {
	return `${JSON.stringify(value, null, '\t')}\n`;
}

function withCrateVersion(filePath, header, version) {
	const text = readFileSync(filePath, 'utf8');
	const pattern = new RegExp(`^(${header}\\nname = "${crateName}"\\nversion = ")[^"\\n]+"$`, 'gm');
	const matches = text.match(pattern)?.length ?? 0;
	if (matches !== 1) {
		throw new Error(`Expected one ${crateName} version entry in ${filePath}, found ${matches}`);
	}
	return text.replace(pattern, `$1${version}"`);
}

// test/dependencies.test.mjs requires the README to state the package version in both places
const readmeVersionPatterns = [
	/^(\*\*Embedded search engine: Tantivy \S+ · Wrapper version: )\S+?(\.\*\*)$/gm,
	/^(\/\/ \{ packageVersion: ')[^'\r\n\u2028\u2029]+(', tantivyVersion: '[^'\r\n\u2028\u2029]+' \})$/gm,
];

function withReadmeVersion(filePath, version) {
	let text = readFileSync(filePath, 'utf8');
	for (const pattern of readmeVersionPatterns) {
		const matches = text.match(pattern)?.length ?? 0;
		if (matches !== 1) {
			throw new Error(`Expected one match of ${pattern} in ${filePath}, found ${matches}`);
		}
		text = text.replace(pattern, (_match, before, after) => `${before}${version}${after}`);
	}
	return text;
}

export function setReleaseVersion(rootDirectory, version) {
	if (!versionPattern.test(version)) {
		throw new Error(`Invalid release version ${version}`);
	}
	const manifestPath = path.join(rootDirectory, 'package.json');
	const manifest = readJson(manifestPath);
	const platformNames = supportedPlatformPackages.map((platform) =>
		platformPackageName(manifest.name, platform.triple),
	);
	manifest.version = version;
	for (const name of platformNames) {
		manifest.optionalDependencies[name] = version;
	}
	validateRootManifest(manifest);

	const lockPath = path.join(rootDirectory, 'package-lock.json');
	const lock = readJson(lockPath);
	const lockRoot = lock.packages[''];
	lock.version = version;
	lockRoot.version = version;
	for (const name of platformNames) {
		const entry = lock.packages[`node_modules/${name}`];
		if (!entry) {
			throw new Error(`package-lock.json has no entry for ${name}`);
		}
		lockRoot.optionalDependencies[name] = version;
		entry.version = version;
		// a registry URL and hash for the previous version would make npm install that version
		delete entry.resolved;
		delete entry.integrity;
	}

	const cargoManifestPath = path.join(rootDirectory, 'Cargo.toml');
	const cargoLockPath = path.join(rootDirectory, 'Cargo.lock');
	const readmePath = path.join(rootDirectory, 'README.md');
	const updates = [
		[manifestPath, formatJson(manifest)],
		[lockPath, formatJson(lock)],
		[cargoManifestPath, withCrateVersion(cargoManifestPath, '\\[package\\]', version)],
		[cargoLockPath, withCrateVersion(cargoLockPath, '\\[\\[package\\]\\]', version)],
		[readmePath, withReadmeVersion(readmePath, version)],
	];
	for (const [filePath, text] of updates) {
		writeFileSync(filePath, text);
	}
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
	const [version] = process.argv.slice(2);
	if (!version) {
		throw new Error('Usage: node scripts/set-release-version.mjs <version>');
	}
	setReleaseVersion(fileURLToPath(new URL('..', import.meta.url)), version);
}
