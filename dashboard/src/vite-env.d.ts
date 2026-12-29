/// <reference types="vite/client" />

interface ImportMetaEnv {
  /** Dev server only: start past the sign-in, for pages whose answers are made up. */
  readonly VITE_DEV_SIGNED_IN?: string
}

interface ImportMeta {
  readonly env: ImportMetaEnv
}
