// Build the Tauri updater manifest (latest.json) for the fork's portable
// Windows package. Verifies the minisign signature against the pubkey in
// src-tauri/tauri.conf.json before writing the manifest.
import fs from 'node:fs';
import path from 'node:path';
import {verifyUpdateSignature} from './updater-signatures.mjs';

const [zipPath, sigPath, outPath] = process.argv.slice(2);
if (!zipPath || !sigPath || !outPath) {
  throw Error('Usage: node scripts/fork-update-manifest.mjs <zip> <sig> <out>');
}
const pkg = JSON.parse(fs.readFileSync('package.json', 'utf8'));
const version = pkg.version;
const repository = process.env.GITHUB_REPOSITORY || 'chen113323/mijia-desktop';
const file = path.basename(zipPath);
if (file !== `mijia-desktop-v${version}-windows-x64-portable.zip`) {
  throw Error(`Unexpected package name for version ${version}: ${file}`);
}
const signature = fs.readFileSync(sigPath, 'utf8').trim();
verifyUpdateSignature(zipPath, signature, version);

const changelog = fs.readFileSync('CHANGELOG.md', 'utf8');
const notes = changelog
  .split(/^## /m)
  .find(section => section.startsWith(version + ' ') || section.startsWith(`[${version}]`))
  ?.trim()
  .slice(0, 16000);
if (!notes) throw Error(`Missing CHANGELOG entry for ${version}.`);

const manifest = {
  version,
  notes,
  pub_date: new Date().toISOString(),
  platforms: {
    'windows-x86_64-portable': {
      signature,
      url: `https://github.com/${repository}/releases/download/v${version}/${file}`,
    },
  },
};
fs.writeFileSync(outPath, JSON.stringify(manifest, null, 2) + '\n');
console.log(`latest.json written for ${version}: ${file}`);
