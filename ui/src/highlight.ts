import hljs from "highlight.js/lib/core";
import python from "highlight.js/lib/languages/python";
import bash from "highlight.js/lib/languages/bash";
import json from "highlight.js/lib/languages/json";
import ini from "highlight.js/lib/languages/ini";

for (const [name, language] of Object.entries({ python, bash, json, toml: ini })) {
  hljs.registerLanguage(name, language);
}

export function highlight(code: string, language: string) {
  return hljs.highlight(code, { language }).value;
}
