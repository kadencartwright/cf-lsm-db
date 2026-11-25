import { Effect, Option } from "effect";
import { FetchHttpClient } from "effect/http";
import { Runtime } from "foldkit";
import "./styles.css";
import { Flags, init, Message, Model, readStoredEmail, update } from "./main.ts";
import { view } from "./view.ts";

/** A stable id in `storage` under `key` (created once). */
const stableId = (storage: Storage, key: string, prefix: string) => {
  const existing = storage.getItem(key);
  if (existing) return existing;
  const id = `${prefix}-${crypto.randomUUID().replaceAll("-", "").slice(0, 20)}`;
  storage.setItem(key, id);
  return id;
};

const application = Runtime.makeApplication({
  Model,
  Flags,
  init,
  update,
  view,
  container: document.getElementById("root"),
  routing: {
    onUrlRequest: (request) => Message.ClickedLink({ request }),
    onUrlChange: (url) => Message.ChangedUrl({ url }),
  },
  resources: FetchHttpClient.layer,
  devTools: { Message },
});

Runtime.run(application, {
  flags: Effect.sync(() => ({
    // The browser (visitor) owns the cart; the session groups one visit; the email arrives with login.
    visitorId: stableId(localStorage, "shop.visitor", "v"),
    sessionId: stableId(sessionStorage, "shop.session", "s"),
    email: readStoredEmail().pipe(Option.filter((e) => e.includes("@"))),
  })),
});
