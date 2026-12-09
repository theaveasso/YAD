FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -o /out/yad-server ./cmd/yad-server && CGO_ENABLED=0 go build -o /out/yad ./cmd/yad

FROM alpine:3.21
COPY --from=build /out/ /usr/local/bin/
VOLUME /data
ENTRYPOINT ["yad-server"]
