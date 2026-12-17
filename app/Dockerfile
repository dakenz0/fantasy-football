FROM node:22-alpine
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev
COPY proto ./proto
COPY src ./src
COPY scripts ./scripts
COPY public ./public
USER node
# docker-compose.yml chooses the service with the command
CMD ["node", "src/query-service.js"]
