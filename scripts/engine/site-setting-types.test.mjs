import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

const names = (path, start, end, name) => {
  const text = readFileSync(new URL(`../../${path}`, import.meta.url), "utf8");
  const from = text.indexOf(start);
  assert.notEqual(from, -1, `${path} has no ${start}`);
  const to = text.indexOf(end, from + start.length);
  assert.notEqual(to, -1, `${path} has no ${JSON.stringify(end)} after ${start}`);
  const found = [...text.slice(from + start.length, to).matchAll(name)].map((match) => match[1]);
  assert.ok(found.includes("camera"), `${path} lists no camera`);
  return found;
};

const engine = names("engine/chromium/src/chrome/browser/ardia/ac_site_settings.cc", "constexpr SettingType kTypes[] = {", "\n};", /\{"(\w+)",/g);

test("Linux passes on every site setting the engine has", () => {
  assert.deepEqual(names("engine/ardiacore-linux/src/ardia/linux/ac_linux_site_controls.cc", "constexpr std::string_view kSettingTypes[] = {", "};", /"(\w+)"/g), engine);
});

test("sites.set accepts every site setting the engine has", () => {
  assert.deepEqual(names("crates/ardia-app/src/control_ops/sites.rs", '"type": schema::one_of(&[', "]", /"(\w+)"/g), engine);
});

test("Settings shows only site settings the engine has", () => {
  const shown = names("crates/ardia-ui/src/settings/data.rs", "pub const SITE_SETTINGS:", "\n];", /\(\s*"(\w+)",/g);
  assert.deepEqual(shown.filter((type) => !engine.includes(type)), []);
});
