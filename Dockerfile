# ---- build stage ----
FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY *.go ./
# CGO disabled -> a fully static binary that runs in a scratch image.
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/scheduler .

# ---- run stage ----
FROM scratch
COPY --from=build /out/scheduler /scheduler
ENV PORT=8080 WORKERS=4 QUEUE_SIZE=100
EXPOSE 8080
ENTRYPOINT ["/scheduler"]
