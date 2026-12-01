FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
RUN go build -o /out/node ./cmd/node

FROM alpine:3.20
COPY --from=build /out/node /usr/local/bin/node
ENTRYPOINT ["/usr/local/bin/node"]
