from crawlos.context import CRAWLOSContext


class CommunicatorContext(CRAWLOSContext):
    def __init__(self, function_id: int):
        self.function_id = function_id
        super().__init__()
