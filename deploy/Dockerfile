FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/receiver ./cmd/receiver && CGO_ENABLED=0 go build -trimpath -o /out/indexer ./cmd/indexer && CGO_ENABLED=0 go build -trimpath -o /out/replay ./cmd/replay && CGO_ENABLED=0 go build -trimpath -o /out/ops ./cmd/ops && CGO_ENABLED=0 go build -trimpath -o /out/normalize ./cmd/normalize && CGO_ENABLED=0 go build -trimpath -o /out/storage ./cmd/storage
RUN CGO_ENABLED=0 go build -trimpath -o /out/mocksite ./cmd/mocksite
FROM alpine:3.22.8
ARG SOURCE_DIGEST=unknown
LABEL org.opencontainers.image.source-digest=$SOURCE_DIGEST
RUN apk upgrade --no-cache && apk add --no-cache ca-certificates && adduser -D -u 10001 apex
COPY --from=build /out/ /usr/local/bin/
USER apex
ENTRYPOINT ["receiver"]
