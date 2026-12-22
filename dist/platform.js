'use strict';

// Platform compatibility helpers for cross-OS / cross-architecture plugin sync.
// The goal is to avoid copying Windows-only executables or native addons to a
// Linux slave (and vice versa), while still allowing cross-platform plugins
// and target-specific binaries to update normally.

const fs = require('fs');
const path = require('path');

const WINDOWS_BINARY = /\.(?:exe|dll|msi)$/i;
const LINUX_BINARY = /\.so(?:\.\d+)*$/i;
const MAC_BINARY = /\.dylib$/i;
const NODE_BINARY = /\.node$/i;
const WINDOWS_SCRIPT = /\.(?:bat|cmd|ps1|vbs|scr)$/i;
const UNIX_SCRIPT = /\.sh$/i;
const MAGIC_EXTENSIONS = new Set(['', '.bin', '.out']);

const ARCH_ALIASES = {
  x64: 'x64',
  x86_64: 'x64',
  amd64: 'x64',
  arm64: 'arm64',
  aarch64: 'arm64',
  arm64e: 'arm64',
  ia32: 'ia32',
  i386: 'ia32',
  i686: 'ia32',
  x86: 'ia32',
  arm: 'arm',
  armv7: 'arm',
  armv7l: 'arm',
  armhf: 'arm',
  ppc64: 'ppc64',
  ppc64le: 'ppc64',
  s390x: 's390x',
  riscv64: 'riscv64',
  loong64: 'loong64'
};

const PLATFORM_AWARE = /process\.(?:platform|arch)\b|\bos\.(?:platform|arch)\s*\(/;
const WINDOWS_REFS = /\.exe\b|powershell|\btaskkill\b/i;
const UNIX_REFS = /\.(?:so|dylib)\b|\/usr\/|\/bin\/(?:sh|bash)\b|\bsystemctl\b|\bchmod\b/i;

function tokensOf(relPath) {
  return String(relPath)
    .toLowerCase()
    .replace(/\\/g, '/')
    .split(/[\/.\-]+/)
    .filter(Boolean);
}

function inferPlatform(relPath) {
  const tokens = tokensOf(relPath);
  let os;
  // The closest path component (e.g. .../win32-x64/...) wins.
  for (let i = tokens.length - 1; i >= 0; i--) {
    const token = tokens[i];
    if (token === 'win32' || token === 'win64' || token === 'windows' || token === 'win') {
      os = 'win32';
      break;
    }
    if (token === 'linux' || token === 'linuxmusl' || token === 'android') {
      os = 'linux';
      break;
    }
    if (token === 'darwin' || token === 'macos' || token === 'osx' || token === 'mac' || token === 'apple') {
      os = 'darwin';
      break;
    }
    if (token === 'unix') {
      os = 'unix';
      break;
    }
  }
  let arch;
  for (let i = tokens.length - 1; i >= 0; i--) {
    const mapped = ARCH_ALIASES[tokens[i]];
    if (mapped) {
      arch = mapped;
      break;
    }
  }
  return { os, arch };
}

function readBinaryOs(file) {
  let fd;
  try {
    fd = fs.openSync(file, 'r');
    const head = Buffer.alloc(4);
    const read = fs.readSync(fd, head, 0, 4, 0);
    if (read < 4) return undefined;
    if (head[0] === 0x4d && head[1] === 0x5a) return 'win32'; // MZ / PE
    if (head[0] === 0x7f && head[1] === 0x45 && head[2] === 0x4c && head[3] === 0x46) return 'linux'; // ELF
    const magic = head.readUInt32BE(0);
    if (magic === 0xfeedface || magic === 0xfeedfacf ||
        magic === 0xcefaedfe || magic === 0xcffaedfe || magic === 0xcafebabe) {
      return 'darwin'; // Mach-O (thin or fat)
    }
  } catch {
    // Missing/unreadable file: treat as unknown.
  } finally {
    if (fd !== undefined) {
      try { fs.closeSync(fd); } catch { /* ignore */ }
    }
  }
  return undefined;
}

function classifyFile(relPath, absPath) {
  const name = path.basename(relPath).toLowerCase();
  const inferred = inferPlatform(relPath);
  let native = false;
  let os;

  if (WINDOWS_BINARY.test(name)) {
    native = true;
    os = 'win32';
  } else if (LINUX_BINARY.test(name)) {
    native = true;
    os = 'linux';
  } else if (MAC_BINARY.test(name)) {
    native = true;
    os = 'darwin';
  } else if (NODE_BINARY.test(name)) {
    native = true;
    os = readBinaryOs(absPath) || inferred.os;
  } else if (WINDOWS_SCRIPT.test(name)) {
    os = 'win32';
  } else if (UNIX_SCRIPT.test(name)) {
    os = 'unix';
  } else if (MAGIC_EXTENSIONS.has(path.extname(name))) {
    const magic = readBinaryOs(absPath);
    if (magic) {
      native = true;
      os = magic;
    }
  }

  const info = {};
  if (native) info.native = true;
  if (os) info.os = os;
  if ((native || os) && inferred.arch) info.arch = inferred.arch;
  return info;
}

function annotateFiles(dir, files) {
  return files.map(file => {
    const info = classifyFile(file.path, path.join(dir, ...file.path.split('/')));
    return Object.keys(info).length ? { ...file, ...info } : file;
  });
}

function isDocumentationLine(line) {
  const trimmed = line.trim();
  if (!trimmed) return false;
  if (trimmed.startsWith('//') || trimmed.startsWith('*') || trimmed.startsWith('/*')) return true;
  return /\b(?:helperText|label|description|changelog|defaultValue)\b/.test(trimmed);
}

function analyzeSource(source) {
  const code = String(source)
    .split(/\r?\n/)
    .filter(line => !isDocumentationLine(line))
    .join('\n');
  return {
    platformAware: PLATFORM_AWARE.test(source),
    winRefs: WINDOWS_REFS.test(code),
    unixRefs: UNIX_REFS.test(code)
  };
}

function isFileCompatible(file, remotePlatform, remoteArch, targetPlatform, targetArch) {
  if (remotePlatform === targetPlatform && remoteArch === targetArch) return true;

  if (file.os) {
    if (file.os === 'unix') {
      if (targetPlatform !== 'linux' && targetPlatform !== 'darwin') return false;
    } else if (file.os !== targetPlatform) {
      return false;
    }
  } else if (file.native && remotePlatform !== targetPlatform) {
    // A native binary without an OS hint is only safe when the OS is the same.
    return false;
  }

  if (file.arch && file.arch !== targetArch) return false;
  return true;
}

function filterFiles(files, remotePlatform, remoteArch, targetPlatform, targetArch) {
  if (remotePlatform === targetPlatform && remoteArch === targetArch) return files;
  return files.filter(file => isFileCompatible(file, remotePlatform, remoteArch, targetPlatform, targetArch));
}

function pluginCompatibility(plugin, remotePlatform, remoteArch, targetPlatform, targetArch) {
  if (remotePlatform === targetPlatform && remoteArch === targetArch) return { compatible: true };

  if (remotePlatform !== targetPlatform) {
    if (targetPlatform !== 'win32' && plugin.winRefs && !plugin.platformAware) {
      return { compatible: false, reason: 'references Windows executables/commands without platform-aware code' };
    }
    if (targetPlatform === 'win32' && plugin.unixRefs && !plugin.platformAware) {
      return { compatible: false, reason: 'references Unix commands/binaries without platform-aware code' };
    }
  }

  const native = (plugin.files || []).filter(file => file.native);
  if (native.length && !native.some(file =>
    isFileCompatible(file, remotePlatform, remoteArch, targetPlatform, targetArch))) {
    return { compatible: false, reason: 'no native binary for the target platform/architecture' };
  }

  return { compatible: true };
}

module.exports = {
  analyzeSource,
  annotateFiles,
  classifyFile,
  filterFiles,
  inferPlatform,
  isFileCompatible,
  pluginCompatibility
};
