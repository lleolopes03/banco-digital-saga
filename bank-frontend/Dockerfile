# syntax=docker/dockerfile:1
FROM node:22-alpine AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci
COPY . .
RUN npm run build -- --configuration production

FROM nginx:1.27-alpine AS runtime
COPY nginx.conf /etc/nginx/templates/default.conf.template
# Expoe ao modelo o DNS do container em NGINX_LOCAL_RESOLVERS.
ENV NGINX_ENTRYPOINT_LOCAL_RESOLVERS=1
# Padrao para o desenvolvimento local, com os servicos rodando no host. Sem barra no final.
ENV ACCOUNT_SERVICE_URL=http://host.docker.internal:8081 \
    TRANSFER_SERVICE_URL=http://host.docker.internal:8082 \
    NOTIFICATION_SERVICE_URL=http://host.docker.internal:8084
COPY --from=build /app/dist/bank-frontend/browser /usr/share/nginx/html
EXPOSE 80
