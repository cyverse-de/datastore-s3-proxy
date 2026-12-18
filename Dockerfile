FROM golang:1.27 AS builder

WORKDIR /build

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ENV CGO_ENABLED=0
RUN go build -ldflags='-w -s' -o /datastore-s3-proxy .

# distroless has no shell, so nobody can exec into a pod that holds the
# iRODS proxy credential.
FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=builder /datastore-s3-proxy /datastore-s3-proxy

EXPOSE 8080

ENTRYPOINT ["/datastore-s3-proxy"]
