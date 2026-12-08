FROM golang:1.22-alpine AS builder
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -ldflags="-s -w" -o /rudis-operator ./cmd

FROM gcr.io/distroless/static:nonroot
COPY --from=builder /rudis-operator /rudis-operator
USER 65532:65532
ENTRYPOINT ["/rudis-operator"]
