export async function copyText(value: string) {
  if (navigator.clipboard && window.isSecureContext) {
    return navigator.clipboard.writeText(value);
  }
  // The LAN console also runs on HTTP, where the Clipboard API is unavailable.
  const textarea = document.createElement("textarea");
  textarea.value = value;
  textarea.style.cssText = "position:fixed;left:-10000px;top:0";
  const previous = document.activeElement as HTMLElement | null;
  document.body.append(textarea);
  try {
    textarea.select();
    if (!document.execCommand("copy")) throw new Error("copy unavailable");
  } finally {
    textarea.remove();
    previous?.focus();
  }
}
