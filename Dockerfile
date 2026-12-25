FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /qkv ./cmd/qkv && mkdir /data

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /qkv /qkv
# A new volume mounted here inherits this owner, so the non-root user can write.
COPY --from=build --chown=nonroot:nonroot /data /data
VOLUME /data
ENTRYPOINT ["/qkv"]
