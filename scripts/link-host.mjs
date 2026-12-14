// Link host-provided runtime peers only; never install into or modify the Pi release.
import { execFileSync } from "node:child_process";
import { realpath, readFile, mkdir, symlink, lstat } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
const repo = dirname(dirname(fileURLToPath(import.meta.url)));
let pkg = process.env.PI_PACKAGE_ROOT;
if (!pkg) {
  const launcher = await realpath(
    execFileSync("sh", ["-c", "command -v pi"], { encoding: "utf8" }).trim(),
  );
  const managed =
    process.env.PI_MANAGED_INSTALL_ROOT ??
    join(dirname(dirname(launcher)), "install");
  try {
    const version = (
      await readFile(join(managed, "current-version"), "utf8")
    ).trim();
    if (!/^[a-zA-Z0-9._+-]+$/.test(version) || [".", ".."].includes(version))
      throw new Error("Invalid managed version");
    pkg = join(
      managed,
      "releases",
      version,
      "node_modules",
      "@earendil-works",
      "pi-coding-agent",
    );
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
    let dir = dirname(launcher);
    while (dir !== dirname(dir)) {
      try {
        if (
          JSON.parse(await readFile(join(dir, "package.json"), "utf8")).name ===
          "@earendil-works/pi-coding-agent"
        ) {
          pkg = dir;
          break;
        }
      } catch (e) {
        if (e.code !== "ENOENT") throw e;
      }
      dir = dirname(dir);
    }
  }
}
if (!pkg)
  throw new Error(
    "Pi package not found; set PI_PACKAGE_ROOT=/absolute/path/to/pi-coding-agent",
  );
pkg = await realpath(resolve(pkg));
const manifest = JSON.parse(await readFile(join(pkg, "package.json"), "utf8"));
if (manifest.name !== "@earendil-works/pi-coding-agent")
  throw new Error("PI_PACKAGE_ROOT must be the Pi package directory");
// Resolve from the SDK, not from the extension or the user's global search path.
// Support both nested dependencies and packages hoisted into an ancestor.
async function peerDirectory(name) {
  if (name === manifest.name) return pkg;
  for (let dir = pkg; ; dir = dirname(dir)) {
    const candidate = join(dir, "node_modules", name);
    try {
      const peer = JSON.parse(await readFile(join(candidate, "package.json"), "utf8"));
      if (peer.name !== name) throw new Error(`Unexpected package in ${candidate}`);
      return await realpath(candidate);
    } catch (error) {
      if (error.code !== "ENOENT") throw error;
    }
    if (dirname(dir) === dir) break;
  }
  throw new Error(`Missing SDK peer ${name}; check PI_PACKAGE_ROOT and its dependencies`);
}
for (const name of [
  "@earendil-works/pi-coding-agent",
  "@earendil-works/pi-ai",
  "@earendil-works/pi-tui",
  "typebox",
]) {
  const target = await peerDirectory(name);
  const dest = join(repo, "node_modules", name);
  await mkdir(dirname(dest), { recursive: true });
  try {
    await lstat(dest);
    throw new Error(
      `Refusing to overwrite ${dest}; rerun npm run setup to recreate local node_modules`,
    );
  } catch (e) {
    if (e.code !== "ENOENT") throw e;
  }
  await symlink(target, dest, "dir");
}
console.log(`Local test peers linked to Pi ${manifest.version}: ${pkg}`);
