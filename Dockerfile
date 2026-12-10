# One image with the gateway and the load-test upstream (M5).
# Stage 1 compiles; stage 2 only carries the binaries (small image, no Go
# toolchain in production).
FROM golang:1.22-alpine AS build
WORKDIR /src

# Dependencies first: this layer is cached until go.mod/go.sum change.
COPY go.mod go.sum* ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -o /out/gateway . && \
    CGO_ENABLED=0 go build -o /out/slowupstream ./cmd/slowupstream

FROM alpine:3.20
COPY --from=build /out/ /usr/local/bin/
