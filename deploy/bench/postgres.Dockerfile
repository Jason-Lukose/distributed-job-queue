FROM postgres:18.7-alpine AS build
RUN apk add --no-cache gcc musl-dev
COPY slowdisk.c /
RUN gcc -O2 -Wall -Werror -shared -fPIC -o /slowdisk.so /slowdisk.c

FROM postgres:18.7-alpine
COPY --from=build /slowdisk.so /usr/local/lib/slowdisk.so
