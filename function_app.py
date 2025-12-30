import os
import json
import uuid
import logging
from datetime import datetime, timezone

import azure.functions as func
from azure.cosmos import CosmosClient
from azure.storage.blob import BlobServiceClient

app = func.FunctionApp(http_auth_level=func.AuthLevel.ANONYMOUS)


def _cosmos_container():
    cosmos_conn = os.environ["COSMOS_CONN"]
    db_name = os.environ.get("COSMOS_DB", "gaaclipsdb")
    container_id = os.environ.get("COSMOS_CONTAINER", "clips")

    cosmos = CosmosClient.from_connection_string(cosmos_conn)
    return cosmos.get_database_client(db_name).get_container_client(container_id)


def _blob_service_and_container():
    # Use your real clips storage if provided; otherwise fallback (dev/local)
    storage_conn = os.environ.get("BLOB_CONN") or os.environ["AzureWebJobsStorage"]
    container_name = os.environ.get("BLOB_CONTAINER", "clips")

    blob_service = BlobServiceClient.from_connection_string(storage_conn)
    return blob_service, container_name


@app.route(route="clips", methods=["GET", "POST", "PUT", "DELETE"])
def clips(req: func.HttpRequest) -> func.HttpResponse:
    try:
        method = req.method.upper()
        cont = _cosmos_container()

        # -------------------------
        # GET /api/clips
        # -------------------------
        if method == "GET":
            items = list(cont.query_items(
                query="""
                    SELECT TOP 20 c.id, c.team, c.title, c.createdAt, c.blobUrl
                    FROM c
                    ORDER BY c.createdAt DESC
                """,
                enable_cross_partition_query=True
            ))
            return func.HttpResponse(
                json.dumps(items, ensure_ascii=False),
                status_code=200,
                mimetype="application/json"
            )

        # -------------------------
        # POST /api/clips?team=...&title=...
        # Body: raw text/bytes (easy for curl)
        # Uploads to Blob + writes metadata to Cosmos
        # -------------------------
        if method == "POST":
            team = (req.params.get("team") or "Unknown").strip()
            title = (req.params.get("title") or "Untitled Clip").strip()

            body = req.get_body()
            if not body:
                return func.HttpResponse(
                    json.dumps({"error": "Missing request body (send raw text or bytes)"}),
                    status_code=400,
                    mimetype="application/json"
                )

            clip_id = str(uuid.uuid4())
            created_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

            blob_service, container_name = _blob_service_and_container()

            # Store as a .txt for now (fine for CW2 proof). You can later switch to .mp4 etc.
            blob_name = f"{clip_id}.txt"
            blob_client = blob_service.get_blob_client(container=container_name, blob=blob_name)
            blob_client.upload_blob(body, overwrite=True)

            blob_url = f"https://{blob_service.account_name}.blob.core.windows.net/{container_name}/{blob_name}"

            doc = {
                "id": clip_id,
                "team": team,          # partition key assumed /team
                "title": title,
                "createdAt": created_at,
                "blobUrl": blob_url
            }
            cont.create_item(body=doc)

            return func.HttpResponse(
                json.dumps(doc, ensure_ascii=False),
                status_code=201,
                mimetype="application/json"
            )

                # -------------------------
        # PUT /api/clips?id=...&title=...
        # Updates metadata in Cosmos (title)
        # -------------------------
        if method == "PUT":
            clip_id = req.params.get("id")
            new_title = req.params.get("title")

            if not clip_id or not new_title:
                return func.HttpResponse(
                    json.dumps({"error": "Missing query params: id and title"}),
                    status_code=400,
                    mimetype="application/json"
                )

            # Find the existing item
            results = list(cont.query_items(
                query="SELECT * FROM c WHERE c.id = @id",
                parameters=[{"name": "@id", "value": clip_id}],
                enable_cross_partition_query=True
            ))

            if not results:
                return func.HttpResponse(
                    json.dumps({"error": "Clip not found", "id": clip_id}),
                    status_code=404,
                    mimetype="application/json"
                )

            item = results[0]
            team_pk = item.get("team")  # partition key assumed /team

            # Update title
            item["title"] = new_title

            # Replace in Cosmos
            cont.replace_item(item=clip_id, body=item)

            return func.HttpResponse(
                json.dumps({"ok": True, "updated": clip_id, "title": new_title}),
                status_code=200,
                mimetype="application/json"
            )


        # -------------------------
        # DELETE /api/clips?id=...
        # Deletes Blob + Cosmos item
        # -------------------------
        if method == "DELETE":
            clip_id = req.params.get("id")
            if not clip_id:
                return func.HttpResponse(
                    json.dumps({"error": "Missing query param: id"}),
                    status_code=400,
                    mimetype="application/json"
                )

            # Find item to get partition key + blob name/url
            results = list(cont.query_items(
                query="SELECT * FROM c WHERE c.id = @id",
                parameters=[{"name": "@id", "value": clip_id}],
                enable_cross_partition_query=True
            ))

            if not results:
                return func.HttpResponse(
                    json.dumps({"error": "Clip not found", "id": clip_id}),
                    status_code=404,
                    mimetype="application/json"
                )

            item = results[0]
            team_pk = item.get("team")  # assumes partition key is /team

            # Delete blob
            blob_url = item.get("blobUrl", "")
            blob_name = blob_url.split("/")[-1] if blob_url else None

            if blob_name:
                blob_service, container_name = _blob_service_and_container()
                blob_client = blob_service.get_blob_client(container=container_name, blob=blob_name)
                blob_client.delete_blob(delete_snapshots="include")

            # Delete cosmos doc
            cont.delete_item(item=clip_id, partition_key=team_pk)

            return func.HttpResponse(
                json.dumps({"ok": True, "deleted": clip_id, "blob": blob_name}, ensure_ascii=False),
                status_code=200,
                mimetype="application/json"
            )

        return func.HttpResponse("Method not allowed", status_code=405)

    except Exception as e:
        logging.exception("Request failed")
        return func.HttpResponse(f"ERROR: {str(e)}", status_code=500)
