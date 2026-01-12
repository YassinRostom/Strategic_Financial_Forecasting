from prefect.logging import get_run_logger

class logger:
    def __init__(self):
        '''
        This class uses prefect get_run_logger logging mechanisim and adds colours to info and critical messages.
        This class was generated to highlight my messages using colors (as prefect adds alot of info messages):
            - Info = purple
            - Critical = red 
        '''
        self.purple = "\033[45m"
        self.red = "\033[41m"
        self.white = "\033[0m"

    def info(self, message):
        logger = get_run_logger()
        logger.info(f"{self.purple}{message}{self.white}")

    def critical(self, message):
        logger = get_run_logger()
        logger.info(f"{self.red}{message}{self.white}")