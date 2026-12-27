// The packaged site puts public/ and ui/ in one folder, so public modules import their
// neighbours by bare name. Load them the same way.
import { cpSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";

const site = mkdtempSync(join(tmpdir(), "public-site-"));
after(() => rmSync(site, { recursive: true, force: true }));
for (const folder of ["agent_service/ui", "public"]) {
  cpSync(fileURLToPath(new URL(`../${folder}`, import.meta.url)), site, { recursive: true });
}
writeFileSync(join(site, "package.json"), '{"type":"module"}');

export const load = (name) => import(pathToFileURL(join(site, name)));
