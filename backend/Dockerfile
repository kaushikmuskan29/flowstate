FROM node:22-alpine AS build
WORKDIR /app

COPY backend/package*.json ./backend/
RUN npm --prefix backend install

COPY backend/tsconfig.json ./backend/
COPY backend/src ./backend/src
COPY migrations ./migrations

RUN npm --prefix backend run build

FROM node:22-alpine
WORKDIR /app
ENV NODE_ENV=production

COPY --from=build /app/backend/package*.json ./backend/
COPY --from=build /app/backend/node_modules ./backend/node_modules
COPY --from=build /app/backend/dist ./backend/dist
COPY --from=build /app/migrations ./migrations

WORKDIR /app/backend
CMD ["node", "dist/api-main.js"]
