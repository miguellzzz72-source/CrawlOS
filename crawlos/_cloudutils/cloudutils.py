import json
import os
import re
import time
from dataclasses import dataclass
from enum import Enum
from typing import Any, Optional, Union

import jwt
import requests
import typer
from rich import print

from crawlos._error import CRAWLOSInitializationError

from .._logger import crawlos_logger
from .authentication import authenticate


# Must be the same as in TS
@dataclass
class CRAWLOSCloudCredentials:
    token: str
    userName: str
    organization: str
    refreshToken: Optional[str] = None


@dataclass
class UserProfile:
    Name: str
    Organization: str

    def __init__(self, **kwargs: Any) -> None:
        self.Name = kwargs.get("Name", "")
        self.Organization = kwargs.get("Organization", "")


class AppLanguages(Enum):
    Node = "node"
    Python = "python"


crawlos_config_file_path = "crawlos-config.yaml"
CRAWLOS_CLOUD_HOST = os.getenv("CRAWLOS_DOMAIN", "cloud.crawlos.dev")
crawlos_env_path = ".crawlos"


def is_token_expired(token: str) -> bool:
    try:
        decoded = jwt.decode(token, options={"verify_signature": False})
        exp: int = decoded.get("exp")
        if not exp:
            return False
        return time.time() >= exp
    except Exception:
        return True


def credentials_exist() -> bool:
    return os.path.exists(os.path.join(crawlos_env_path, "credentials"))


def delete_credentials() -> None:
    credentials_path = os.path.join(crawlos_env_path, "credentials")
    if os.path.exists(credentials_path):
        os.unlink(credentials_path)


def write_credentials(credentials: CRAWLOSCloudCredentials) -> None:
    os.makedirs(crawlos_env_path, exist_ok=True)
    with open(os.path.join(crawlos_env_path, "credentials"), "w", encoding="utf-8") as f:
        json.dump(credentials.__dict__, f)


def check_read_file(path: str, encoding: str = "utf-8") -> Union[str, bytes]:
    # Check if file exists and is a file
    if not os.path.exists(path):
        raise FileNotFoundError(f"File {path} does not exist")
    if not os.path.isfile(path):
        raise IsADirectoryError(f"Path {path} is not a file")

    # Read file content
    with open(path, encoding=encoding) as f:
        return f.read()


@dataclass
class CloudAPIErrorResponse:
    message: str
    status_code: int
    request_id: str
    detailed_error: Optional[str] = None


def is_cloud_api_error_response(obj: Any) -> bool:
    return (
        isinstance(obj, dict)
        and "message" in obj
        and isinstance(obj["message"], str)
        and "statusCode" in obj
        and isinstance(obj["statusCode"], int)
        and "requestID" in obj
        and isinstance(obj["requestID"], str)
    )


def handle_api_errors(label: str, e: requests.exceptions.RequestException) -> None:
    if hasattr(e, "response") and e.response is not None:
        resp = e.response.json()
        if is_cloud_api_error_response(resp):
            message = f"[{resp['requestID']}] {label}: {resp['message']}."
            crawlos_logger.error(message)
            raise CRAWLOSInitializationError(message)


def is_valid_username(value: str) -> Union[bool, str]:
    if len(value) < 3 or len(value) > 30:
        return "Username must be 3~30 characters long"
    if not re.match("^[a-z0-9_]+$", value):
        return "Username must contain only lowercase letters, numbers, and underscores."
    return True


def check_user_profile(credentials: CRAWLOSCloudCredentials) -> bool:
    bearer_token = f"Bearer {credentials.token}"
    try:
        response = requests.get(
            f"https://{CRAWLOS_CLOUD_HOST}/v1alpha1/user/profile",
            headers={
                "Content-Type": "application/json",
                "Authorization": bearer_token,
            },
        )
        response.raise_for_status()
        profile = UserProfile(**response.json())
        credentials.userName = profile.Name
        credentials.organization = profile.Organization
        return True
    except requests.exceptions.RequestException as e:
        error_label = "Failed to login"
        if hasattr(e, "response") and e.response is not None:
            resp = e.response.json()
            if is_cloud_api_error_response(resp):
                if "user not found in CRAWLOS Cloud" not in resp["message"]:
                    handle_api_errors(error_label, e)
                    exit(1)
        else:
            crawlos_logger.error(f"{error_label}: {str(e)}")
            exit(1)
    return False


def register_user(credentials: CRAWLOSCloudCredentials) -> None:
    print("Please register for CRAWLOS Cloud")

    user_name = None
    while not user_name:
        user_name = typer.prompt("Choose your username")
        validation_result = is_valid_username(user_name)
        if validation_result is not True:
            print(f"[red]Invalid username: {validation_result}[/red]")
            user_name = None
            continue

    bearer_token = f"Bearer {credentials.token}"
    try:
        # Register user
        response = requests.put(
            f"https://{CRAWLOS_CLOUD_HOST}/v1alpha1/user",
            json={
                "name": user_name,
            },
            headers={
                "Content-Type": "application/json",
                "Authorization": bearer_token,
            },
        )
        response.raise_for_status()

        # Get user profile
        response = requests.get(
            f"https://{CRAWLOS_CLOUD_HOST}/v1alpha1/user/profile",
            headers={
                "Content-Type": "application/json",
                "Authorization": bearer_token,
            },
        )
        response.raise_for_status()
        profile = UserProfile(**response.json())
        credentials.userName = profile.Name
        credentials.organization = profile.Organization
        print(f"[green]Successfully registered as {credentials.userName}[/green]")

    except requests.exceptions.RequestException as e:
        error_label = f"Failed to register user {user_name}"
        if hasattr(e, "response") and e.response is not None:
            handle_api_errors(error_label, e)
        else:
            crawlos_logger.error(f"{error_label}: {str(e)}")
        exit(1)


def check_credentials() -> CRAWLOSCloudCredentials:
    empty_credentials = CRAWLOSCloudCredentials(token="", userName="", organization="")

    if not credentials_exist():
        return empty_credentials

    try:
        with open(os.path.join(crawlos_env_path, "credentials"), "r") as f:
            cred_data = json.load(f)
            credentials = CRAWLOSCloudCredentials(**cred_data)

        # Trim trailing /r /n
        credentials.token = credentials.token.strip()

        if is_token_expired(credentials.token):
            print("Credentials expired. Logging in again...")
            delete_credentials()
            return empty_credentials

        return credentials
    except Exception as e:
        crawlos_logger.error(f"Error loading credentials: {str(e)}")
        return empty_credentials


def get_cloud_credentials() -> CRAWLOSCloudCredentials:
    # Check if credentials exist and are not expired
    credentials = check_credentials()

    # Log in the user
    if not credentials.token:
        auth_response = authenticate()
        if auth_response is None:
            crawlos_logger.error("Failed to login. Exiting...")
            exit(1)
        credentials.token = auth_response.token
        credentials.refreshToken = auth_response.refresh_token
        write_credentials(credentials)

    # Check if the user exists in CRAWLOS Cloud
    user_exists = check_user_profile(credentials)
    if user_exists:
        write_credentials(credentials)
        print(f"[green]Successfully logged in as {credentials.userName}[/green]")
        return credentials

    # User doesn't exist, register the user in CRAWLOS Cloud
    register_user(credentials)
    write_credentials(credentials)

    return credentials
