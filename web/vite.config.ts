import { defineConfig } from 'vite'

export default defineConfig({
  base: process.env.GRAPEVINE_BASE_PATH ?? '/grapevine/',
  build: {
    sourcemap: true,
    target: 'es2022',
  },
  test: {
    environment: 'happy-dom',
  },
})
