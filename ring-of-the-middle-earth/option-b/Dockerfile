FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN go build -o /rotr ./cmd/rotr

FROM alpine:3.19
RUN apk add --no-cache ca-certificates
WORKDIR /app
COPY --from=build /rotr /app/rotr
ENV HTTP_ADDR=:8080
ENV MAP_CONFIG=/config/map.conf
ENV UNITS_CONFIG=/config/units.conf
EXPOSE 8080
ENTRYPOINT ["/app/rotr"]
