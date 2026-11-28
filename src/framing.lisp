(in-package #:grpc-backend-http2)

;;; Length-prefixed gRPC-over-HTTP/2 frame (gRPC HTTP/2 spec).
;;;   1-byte compressed-flag | 4-byte big-endian length | message octets
;;; Flag 1 = payload is grpc-encoding compressed (gzip/deflate).

(defparameter *grpc-status-names*
  #(:ok :cancelled :unknown :invalid-argument :deadline-exceeded
    :not-found :already-exists :permission-denied :resource-exhausted
    :failed-precondition :aborted :out-of-range :unimplemented
    :internal :unavailable :data-loss :unauthenticated)
  "grpc-status wire integers 0..16 → keywords (no :grpc-status- prefix).")

(defun frame-message (octets &optional compressed)
  "Wrap OCTETS in a 5-byte gRPC prefix. COMPRESSED non-nil sets flag 1."
  (let* ((payload (coerce octets '(vector (unsigned-byte 8))))
         (n (length payload))
         (out (make-array (+ 5 n) :element-type '(unsigned-byte 8))))
    (setf (aref out 0) (if compressed 1 0))
    (setf (aref out 1) (ldb (byte 8 24) n)
          (aref out 2) (ldb (byte 8 16) n)
          (aref out 3) (ldb (byte 8 8) n)
          (aref out 4) (ldb (byte 8 0) n))
    (replace out payload :start1 5)
    out))

(defun unframe-message (octets)
  "Return (values payload compressed-p) from a single gRPC frame.
   Empty/missing body → empty payload. Does not decompress. The payload is a
   copy: codecs take whole octet vectors, and stream bodies keep growing.
   Views need codecs that take (octets start end) (arrow-protocol#8, phase 4)."
  (let ((buf (cond
               ((null octets)
                (make-array 0 :element-type '(unsigned-byte 8)))
               ((and (vectorp octets) (not (stringp octets)))
                (coerce octets '(vector (unsigned-byte 8))))
               (t
                (error 'grpc-protocol:grpc-error
                       :status :internal
                       :message "gRPC response body must be octets")))))
    (when (zerop (length buf))
      (return-from unframe-message
        (values (make-array 0 :element-type '(unsigned-byte 8)) nil)))
    (when (< (length buf) 5)
      (error 'grpc-protocol:grpc-error
             :status :internal
             :message "short grpc frame"))
    (let* ((flag (aref buf 0))
           (n (+ (ash (aref buf 1) 24)
                 (ash (aref buf 2) 16)
                 (ash (aref buf 3) 8)
                 (aref buf 4)))
           (compressed (plusp (logand flag 1))))
      (when (> (+ 5 n) (length buf))
        (error 'grpc-protocol:grpc-error
               :status :internal
               :message "truncated grpc frame"))
      (values (subseq buf 5 (+ 5 n)) compressed))))

(defun unframe-next (octets &key (start 0))
  "Parse one gRPC frame from OCTETS at START.
   Incomplete → (values nil start). Else (values payload next-index compressed-p)."
  (let ((buf (coerce octets '(vector (unsigned-byte 8))))
        (end (length octets)))
    (when (< (- end start) 5)
      (return-from unframe-next (values nil start)))
    (let* ((flag (aref buf start))
           (n (+ (ash (aref buf (+ start 1)) 24)
                 (ash (aref buf (+ start 2)) 16)
                 (ash (aref buf (+ start 3)) 8)
                 (aref buf (+ start 4))))
           (compressed (plusp (logand flag 1))))
      (when (> (+ start 5 n) end)
        (return-from unframe-next (values nil start)))
      (values (subseq buf (+ start 5) (+ start 5 n))
              (+ start 5 n)
              compressed))))

(defun concat-frames (payloads)
  "Join PAYLOADS into one request body of gRPC frames: one allocation, each
   payload copied once (#12; framing each and then CONCATENATE copied every
   byte twice). APPLY on a long payload list could also exceed
   CALL-ARGUMENTS-LIMIT."
  (let* ((total (loop for p in payloads sum (+ 5 (length p))))
         (out (make-array total :element-type '(unsigned-byte 8)))
         (i 0))
    (dolist (p payloads out)
      (let ((n (length p)))
        (setf (aref out i) 0
              (aref out (+ i 1)) (ldb (byte 8 24) n)
              (aref out (+ i 2)) (ldb (byte 8 16) n)
              (aref out (+ i 3)) (ldb (byte 8 8) n)
              (aref out (+ i 4)) (ldb (byte 8 0) n))
        (replace out p :start1 (+ i 5))
        (incf i (+ 5 n))))))

(defun grpc-status-code (status)
  "Keyword / integer / digit string → grpc-status wire integer (0..16), else 2."
  (cond
    ((integerp status)
     (if (<= 0 status 16) status 2))
    ((keywordp status)
     (or (position status *grpc-status-names* :test #'eq) 2))
    ((stringp status)
     (grpc-status-code (grpc-status-keyword status)))
    (t 2)))

(defun grpc-status-keyword (value)
  "Coerce a grpc-status header/trailer (integer, digit string, or name) to a keyword."
  (cond
    ((null value) :unknown)
    ((keywordp value) value)
    ((integerp value)
     (if (<= 0 value 16)
         (aref *grpc-status-names* value)
         :unknown))
    ((stringp value)
     (let* ((s (string-trim '(#\Space #\Tab) value))
            (n (ignore-errors (parse-integer s :junk-allowed t))))
       (cond
         ((and n (every #'digit-char-p s))
          (grpc-status-keyword n))
         (t
          (let ((k (intern (string-upcase (substitute #\- #\_ s)) :keyword)))
            (if (find k *grpc-status-names* :test #'eq) k :unknown))))))
    (t :unknown)))

(defun format-grpc-timeout (timeout)
  "gRPC Timeout header: integer seconds → nS; ratio/float → milliseconds (n m)."
  (cond
    ((null timeout) nil)
    ((stringp timeout) timeout)
    ((integerp timeout) (format nil "~DS" timeout))
    ((realp timeout)
     (format nil "~Dm" (max 0 (round (* timeout 1000)))))
    (t nil)))
