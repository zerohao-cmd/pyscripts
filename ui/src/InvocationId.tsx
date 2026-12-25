import { createSignal, onCleanup, Show, type Component, type JSX } from "solid-js";
import { copyText } from "./clipboard";
import { Icon } from "./icons";

export const InvocationId: Component<{ id: string }> = (props) => {
  const [copied, setCopied] = createSignal(false);
  let reset: ReturnType<typeof setTimeout> | undefined;
  onCleanup(() => clearTimeout(reset));
  const copy: JSX.EventHandler<HTMLButtonElement, MouseEvent> = async (event) => {
    event.stopPropagation();
    const button = event.currentTarget;
    try {
      await copyText(props.id);
      setCopied(true);
      clearTimeout(reset);
      reset = setTimeout(() => setCopied(false), 1800);
    } catch {
      window.getSelection()?.selectAllChildren(button);
    }
  };
  return (
    <button type="button" class="invocation-id mono" onClick={copy}
      title={copied() ? "已复制" : `复制调用 ID ${props.id}`}
      aria-label={copied() ? "已复制调用 ID" : `复制调用 ID ${props.id}`}>
      {props.id}
      <Show when={copied()} fallback={<Icon name="copy" size={13} />}><Icon name="check" size={13} /></Show>
    </button>
  );
};
