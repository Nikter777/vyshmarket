FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
ARG SERVICE
ARG GOFLAGS=
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/service ./cmd/${SERVICE}

FROM alpine:3.24
COPY --from=build /out/service /usr/local/bin/vyshmarket
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/vyshmarket"]
