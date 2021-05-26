ARG docker_registry
FROM golang:1.15.6-alpine3.13 AS TEMP_BUILD_IMAGE
ENV APP_HOME=/usr/app/
WORKDIR $APP_HOME
COPY . .
RUN go mod download \
  && GOOS=linux GOARCH=amd64 go build -o falcon-net .

FROM alpine:3.13
ENV ARTIFACT_NAME=game-server-1.0-SNAPSHOT-all.jar
ENV APP_HOME=/usr/app/
WORKDIR $APP_HOME
COPY --from=TEMP_BUILD_IMAGE $APP_HOME/falcon-net falcon-net
RUN chmod +x falcon-net
ENTRYPOINT ["/usr/app/falcon-net"]