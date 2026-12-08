-- | fd をガードオブジェクトで包む I/O 待ち(試作)。
module System.IO.Guarded
    ( module System.IO.Guarded.Core
    , module System.IO.Guarded.Posix
    ) where

import System.IO.Guarded.Core
import System.IO.Guarded.Posix
