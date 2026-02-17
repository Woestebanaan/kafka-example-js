FROM node:22-slim AS build
WORKDIR /app

COPY package.json ./
RUN npm install --omit=dev

FROM node:22-slim AS runtime
WORKDIR /app

COPY --from=build /app/node_modules ./node_modules
COPY . .

USER 1000
ENTRYPOINT ["node", "index.js"]
