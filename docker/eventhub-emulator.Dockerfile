FROM golang:1.24-alpine AS healthcheck-build

WORKDIR /src
COPY docker/eventhub-emulator-healthcheck.go .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /healthcheck ./eventhub-emulator-healthcheck.go

FROM mcr.microsoft.com/azure-messaging/eventhubs-emulator:latest

COPY --from=healthcheck-build /healthcheck /healthcheck
# Bake config into the image to avoid file bind-mount issues in Docker-in-Docker / WSL2 environments
COPY docker/emulator-config.json /Eventhubs_Emulator/ConfigFiles/Config.json

HEALTHCHECK --interval=10s --timeout=5s --start-period=60s --retries=12 CMD ["/healthcheck"]
