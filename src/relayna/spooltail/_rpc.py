def _is_transient(exc: Exception) -> bool:
    from grpc import StatusCode  # ty: ignore[unresolved-import]
    from grpc.aio import AioRpcError  # ty: ignore[unresolved-import]

    return isinstance(exc, AioRpcError) and exc.code() in {StatusCode.DEADLINE_EXCEEDED, StatusCode.UNAVAILABLE}
