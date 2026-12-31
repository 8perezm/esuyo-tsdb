# The website: product page at / and documentation at /docs.
#   docker build -t esuyo-tsdb-site services/website
#   docker run -d --restart unless-stopped -p 8080:8080 esuyo-tsdb-site
# It serves plain HTTP on port 8080. Put your HTTPS proxy in front of it.

# Built once on the build machine: the pages are the same for every processor.
FROM --platform=$BUILDPLATFORM node:26-alpine AS build
WORKDIR /site
ENV ASTRO_TELEMETRY_DISABLED=1
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY . .
RUN npm run build && npm run check

FROM nginxinc/nginx-unprivileged:stable-alpine
COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /site/dist /usr/share/nginx/html
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=3s CMD wget -q -O /dev/null http://127.0.0.1:8080/robots.txt || exit 1
