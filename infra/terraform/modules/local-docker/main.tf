locals {
  emulator_conn_str = "Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OteiomfmkbI=;UseDevelopmentEmulator=true;EntityPath=${var.eventhub_name}"
}

resource "terraform_data" "compose_up" {
  triggers_replace = [var.eventhub_name]

  provisioner "local-exec" {
    command     = "docker compose -f ${path.root}/../../docker/docker-compose.yml up -d --build"
    working_dir = path.root
  }

  provisioner "local-exec" {
    when        = destroy
    command     = "docker compose -f ${path.root}/../../docker/docker-compose.yml down"
    working_dir = path.root
  }
}
