"""Thread-safe DuckDB connection pool for efficient resource management."""

import duckdb
import queue
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Optional, List
from loguru import logger


class DuckDBPool:
    """Thread-safe connection pool for DuckDB.
    
    Manages a pool of DuckDB connections that can be reused across operations,
    reducing connection overhead and improving performance.
    
    Example:
        >>> pool = DuckDBPool("data/catalog.duckdb", pool_size=4)
        >>> with pool.get_connection() as conn:
        ...     result = conn.execute("SELECT * FROM table").fetchall()
        >>> pool.close()
    """
    
    def __init__(
        self, 
        db_path: str, 
        pool_size: int = 4,
        threads: Optional[int] = None,
        memory_limit: str = "4GB",
        temp_directory: str = "data/temp"
    ):
        """Initialize connection pool.
        
        Args:
            db_path: Path to DuckDB database file
            pool_size: Number of connections in pool (default: 4)
            threads: Number of threads for DuckDB (default: auto)
            memory_limit: Memory limit for DuckDB (default: 4GB)
        """
        self.db_path = Path(db_path)
        self.pool_size = pool_size
        self.threads = threads
        self.memory_limit = memory_limit
        self.temp_directory = Path(temp_directory)
        
        self._pool: queue.Queue = queue.Queue(maxsize=pool_size)
        self._connections: List[duckdb.DuckDBPyConnection] = []
        self._lock = threading.Lock()
        self._closed = False
        
        # Initialize pool
        self._initialize_pool()
        
        logger.info(
            f"DuckDB connection pool initialized: {pool_size} connections, "
            f"memory_limit={memory_limit}"
        )
    
    def _initialize_pool(self):
        """Create initial pool connections."""
        for i in range(self.pool_size):
            conn = self._create_connection()
            self._connections.append(conn)
            self._pool.put(conn)
            logger.debug(f"Created connection {i+1}/{self.pool_size}")
    
    def _create_connection(self) -> duckdb.DuckDBPyConnection:
        """Create a new DuckDB connection with optimized settings."""
        # Ensure parent directory exists
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        
        # Create connection
        conn = duckdb.connect(str(self.db_path))
        self.temp_directory.mkdir(parents=True, exist_ok=True)
        
        # Configure performance settings
        if self.threads:
            conn.execute(f"SET threads TO {self.threads}")

        conn.execute(f"SET memory_limit = '{self.memory_limit}'")
        conn.execute(f"SET temp_directory = '{self.temp_directory.as_posix()}'")
        
        # Enable progress bar for long queries (optional)
        # conn.execute("SET enable_progress_bar = true")
        
        return conn
    
    @contextmanager
    def get_connection(self, timeout: float = 30.0):
        """Get a connection from the pool.
        
        Args:
            timeout: Maximum time to wait for available connection (seconds)
            
        Yields:
            DuckDB connection
            
        Raises:
            queue.Empty: If no connection available within timeout
            RuntimeError: If pool is closed
            
        Example:
            >>> with pool.get_connection() as conn:
            ...     result = conn.execute("SELECT COUNT(*) FROM table").fetchone()
        """
        if self._closed:
            raise RuntimeError("Connection pool is closed")
        
        conn = None
        try:
            # Get connection from pool
            conn = self._pool.get(timeout=timeout)
            logger.debug("Connection acquired from pool")
            yield conn
            
        except queue.Empty:
            logger.error(f"No connection available after {timeout}s timeout")
            raise
            
        finally:
            # Return connection to pool
            if conn is not None:
                try:
                    # Verify connection is still healthy
                    conn.execute("SELECT 1")
                    self._pool.put(conn)
                    logger.debug("Connection returned to pool")
                except Exception as e:
                    logger.warning(f"Connection health check failed, recreating: {e}")
                    # Create new connection to replace unhealthy one
                    new_conn = self._create_connection()
                    self._connections.append(new_conn)
                    self._pool.put(new_conn)
    
    def execute_query(
        self, 
        query: str, 
        parameters: Optional[tuple] = None,
        fetch_all: bool = True
    ):
        """Execute a query using a pooled connection.
        
        Convenience method that automatically manages connection lifecycle.
        
        Args:
            query: SQL query to execute
            parameters: Query parameters (optional)
            fetch_all: If True, fetch all results; if False, fetch one
            
        Returns:
            Query results
            
        Example:
            >>> results = pool.execute_query("SELECT * FROM table WHERE id = ?", (123,))
        """
        with self.get_connection() as conn:
            if parameters:
                result = conn.execute(query, parameters)
            else:
                result = conn.execute(query)
            
            return result.fetchall() if fetch_all else result.fetchone()
    
    def get_pool_stats(self) -> dict:
        """Get current pool statistics.
        
        Returns:
            Dictionary with pool metrics
        """
        return {
            'pool_size': self.pool_size,
            'available_connections': self._pool.qsize(),
            'total_connections': len(self._connections),
            'db_path': str(self.db_path),
            'closed': self._closed
        }
    
    def close(self):
        """Close all connections in the pool.
        
        Should be called when the pool is no longer needed.
        """
        if self._closed:
            return
        
        with self._lock:
            if self._closed:
                return
            
            self._closed = True
            
            # Close all connections
            while not self._pool.empty():
                try:
                    conn = self._pool.get_nowait()
                    conn.close()
                except queue.Empty:
                    break
            
            # Close any remaining connections
            for conn in self._connections:
                try:
                    conn.close()
                except Exception as e:
                    logger.warning(f"Error closing connection: {e}")
            
            self._connections.clear()
            logger.info("Connection pool closed")
    
    def __enter__(self):
        """Context manager entry."""
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit - automatically close pool."""
        self.close()
        return False
    
    def __del__(self):
        """Cleanup on garbage collection."""
        self.close()


if __name__ == "__main__":
    # Test connection pool
    from src.utils.logger import setup_logging
    setup_logging()
    
    # Create test database
    test_db = Path("data/test_pool.duckdb")
    test_db.parent.mkdir(parents=True, exist_ok=True)
    
    # Initialize pool
    with DuckDBPool(str(test_db), pool_size=2) as pool:
        # Test basic query
        result = pool.execute_query("SELECT 1 + 1 as result")
        print(f"Test query result: {result}")
        
        # Test multiple concurrent connections
        with pool.get_connection() as conn1:
            with pool.get_connection() as conn2:
                r1 = conn1.execute("SELECT 'Connection 1' as name").fetchone()
                r2 = conn2.execute("SELECT 'Connection 2' as name").fetchone()
                print(f"Concurrent results: {r1}, {r2}")
        
        # Print stats
        stats = pool.get_pool_stats()
        print(f"Pool stats: {stats}")
    
    # Cleanup
    test_db.unlink(missing_ok=True)
    print("Connection pool test completed!")
