from sqlalchemy.orm import Session

from crawlos.context import CRAWLOSContext


class TransactionContext(CRAWLOSContext):

    def __init__(self, session: Session, function_id: int):
        self.session = session
        self.function_id = function_id
        super().__init__()
