FROM node:24-slim AS installer

RUN corepack enable

WORKDIR /app

COPY package.json pnpm-lock.yaml pnpm-workspace.yaml ./

RUN pnpm install --frozen-lockfile

FROM installer AS builder

ENV NODE_OPTIONS=--dns-result-order=ipv4first

COPY . .

RUN pnpm run build

FROM node:24-slim

RUN corepack enable

WORKDIR /app

ENV NODE_ENV=production
ENV PORT=8000

COPY --from=builder /app/package.json /app/pnpm-lock.yaml /app/pnpm-workspace.yaml ./
RUN pnpm install --frozen-lockfile --prod

COPY --from=builder /app/dist ./dist

EXPOSE 8000

CMD ["pnpm", "start"]
